//! Draw the chart of the real-software run (`examples/orders22/bench.py`).
//!
//! Reads every `*.csv` in `results/real_orders22` (one row per question a real
//! DuckDB client asked through its chorusdb node) and writes
//! `docs/charts/real_orders22.svg`: how long a client waited for its 22
//! answers, against the number of clients, with and without sharing.
//!
//! ```text
//! cargo run --release -p chorusdb-experiments --bin chart_real
//! ```
//!
//! It also writes `docs/charts/real_orders22_swarm.svg`: the swarm's line on its
//! own scale, next to the wait of the first client to arrive.
//!
//! Another set of runs: `chart_real <results folder> <chart file> <title>`.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use chorusdb_experiments::chart::{Label, LineChart, Series, AQUA, ORANGE, VIOLET};

/// One question a client asked: (question, seconds, ok, second it started).
type Asked = (u32, f64, bool, f64);
/// (arm, clients, seed) -> client -> its questions, in the order asked.
type Runs = BTreeMap<(String, usize, u64), BTreeMap<usize, Vec<Asked>>>;

fn load(dir: &Path) -> (Runs, Vec<String>) {
    let mut runs = Runs::new();
    let mut notes = Vec::new();
    let mut files: Vec<_> =
        fs::read_dir(dir).expect("results folder").filter_map(|e| e.ok()).map(|e| e.path()).collect();
    files.sort();
    for path in files.into_iter().filter(|p| p.extension().is_some_and(|x| x == "csv")) {
        for line in fs::read_to_string(&path).expect("readable results").lines() {
            if let Some(note) = line.strip_prefix('#') {
                notes.push(note.trim().to_string());
                continue;
            }
            let f: Vec<&str> = line.split(',').collect();
            if f.len() != 8 || f[0] == "arm" {
                continue;
            }
            let key = (f[0].to_string(), f[1].parse().unwrap(), f[2].parse().unwrap());
            let row = (f[4].parse().unwrap(), f[6].parse().unwrap(), f[7] == "1", f[5].parse().unwrap());
            runs.entry(key).or_default().entry(f[3].parse().unwrap()).or_default().push(row);
        }
    }
    notes.dedup();
    (runs, notes)
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    if v.is_empty() {
        return f64::NAN;
    }
    let n = v.len();
    if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    }
}

/// What one run says, as the typical client saw it.
struct RunSummary {
    /// Seconds a client waited for the eight tables to open and its 22
    /// answers, pauses not counted: the middle client.
    wait: f64,
    /// Seconds for a client's first question: the middle client.
    first: f64,
    /// The same wait as `wait`, for the client that started first.
    first_client: f64,
    /// The middle question of all questions asked.
    question: f64,
    /// Answers that were wrong or failed.
    wrong: usize,
    /// Questions asked.
    asked: usize,
}

fn summarize(clients: &BTreeMap<usize, Vec<Asked>>) -> RunSummary {
    let wait = median(clients.values().map(|qs| qs.iter().map(|q| q.1).sum()).collect());
    let started = |qs: &Vec<Asked>| qs.iter().map(|q| q.3).fold(f64::MAX, f64::min);
    let first_client = clients
        .values()
        .min_by(|a, b| started(a).total_cmp(&started(b)))
        .map_or(f64::NAN, |qs| qs.iter().map(|q| q.1).sum());
    // Rows are in the order asked: the row after "open" (question 0) is the first question.
    let first = median(clients.values().filter_map(|qs| qs.iter().find(|q| q.0 > 0).map(|q| q.1)).collect());
    let all: Vec<f64> = clients.values().flatten().filter(|q| q.0 > 0).map(|q| q.1).collect();
    let wrong = clients.values().flatten().filter(|q| !q.2).count();
    RunSummary { wait, first, first_client, asked: all.len(), question: median(all), wrong }
}

fn secs(v: f64) -> String {
    if v >= 100.0 {
        format!("{v:.0}")
    } else {
        format!("{v:.1}")
    }
}

/// The sentence the TPC asks for wherever results of work derived from one
/// of its benchmarks are shown (TPC Policies 6.20, section 8.1.5).
const DERIVED: [&str; 2] = [
    "This workload is derived from the TPC-H Benchmark and is not comparable to published TPC-H Benchmark results,",
    "as this implementation does not comply with all requirements of the TPC-H Benchmark.",
];

fn whole(v: f64) -> String {
    format!("{v:.0}")
}

fn main() {
    // chart_real [results folder] [chart file] [title]
    let mut args = std::env::args().skip(1);
    let dir = args.next().unwrap_or_else(|| "results/real_orders22".to_string());
    let out = args.next().unwrap_or_else(|| "docs/charts/real_orders22.svg".to_string());
    let title = args.next().unwrap_or_else(|| {
        "Real DuckDB clients, data far away: how long a client waits for its 22 answers".to_string()
    });
    let (runs, notes) = load(Path::new(&dir));
    for n in &notes {
        println!("# {n}");
    }
    // (arm, clients) -> summaries, one per seed.
    let mut by_point: BTreeMap<(String, usize), Vec<RunSummary>> = BTreeMap::new();
    for ((arm, clients, _seed), per_client) in &runs {
        by_point.entry((arm.clone(), *clients)).or_default().push(summarize(per_client));
    }
    println!("arm,clients,runs,wait_s,wait_low_s,wait_high_s,first_question_s,median_question_s,asked,wrong");
    // Most points have the same number of runs; the chart names the ones that do not.
    let usual = by_point.values().map(|r| r.len()).max().unwrap_or(0);
    let mut fewer = Vec::new();
    let mut series = Vec::new();
    for (arm, name, color) in [("baseline", "Origin only (no sharing)", ORANGE), ("swarm", "Swarm", VIOLET)] {
        let mut points = Vec::new();
        let mut band = Vec::new();
        for ((a, clients), runs) in &by_point {
            if a != arm {
                continue;
            }
            let waits: Vec<f64> = runs.iter().map(|r| r.wait).collect();
            let (low, high) = waits.iter().fold((f64::MAX, f64::MIN), |(l, h), w| (l.min(*w), h.max(*w)));
            let mid = median(waits);
            println!(
                "{arm},{clients},{},{mid:.2},{low:.2},{high:.2},{:.2},{:.3},{},{}",
                runs.len(),
                median(runs.iter().map(|r| r.first).collect()),
                median(runs.iter().map(|r| r.question).collect()),
                runs.iter().map(|r| r.asked).sum::<usize>(),
                runs.iter().map(|r| r.wrong).sum::<usize>(),
            );
            if runs.len() != usual {
                let plural = if runs.len() == 1 { "" } else { "s" };
                let short = name.split(" (").next().unwrap_or(name).to_lowercase();
                fewer.push(format!("{short} at {clients} clients ({} run{plural})", runs.len()));
            }
            points.push((*clients as f64, mid));
            band.push((low, high));
        }
        let mut labels = Vec::new();
        if let Some(last) = points.len().checked_sub(1) {
            labels.push(Label::right(last, format!("{} s", secs(points[last].1))));
            labels.push(Label::above(0, format!("{} s", secs(points[0].1))));
        }
        series.push(Series { name: name.to_string(), color, points, band, labels });
    }
    series.retain(|s| s.points.len() >= 2);
    if series.len() < 2 {
        eprintln!("not enough results to draw");
        return;
    }
    // Only one of the two "alone" labels: the lines start at the same place.
    series[0].labels.truncate(1);
    // The swarm's best point is the one the reader should be able to read off.
    let swarm = &series[1].points;
    if let Some(best) = (0..swarm.len()).min_by(|a, b| swarm[*a].1.total_cmp(&swarm[*b].1)) {
        if best != 0 && best + 1 != swarm.len() {
            let text = format!("{} s", secs(swarm[best].1));
            series[1].labels.push(Label::above(best, text));
        }
    }
    let ticks: Vec<f64> = series[1].points.iter().map(|p| p.0).collect();
    let mut subtitle = vec![
        "Each client is a real DuckDB process reading the Orders-22 data (95 MB of Parquet) through its own ChorusDB node,".to_string(),
        "all on one machine. The origin is held to 50 Mbit/s and answers 100 ms late. Clients join within 30 s.".to_string(),
        format!("Line: the middle client, middle of {usual} runs. Shading: lowest to highest run."),
    ];
    if !fewer.is_empty() {
        subtitle.push(format!("Fewer runs: {}.", fewer.join("; ")));
    }
    subtitle.extend(DERIVED.map(String::from));
    // The second chart: the swarm on its own scale, and the client that arrives first.
    let mut first_points = Vec::new();
    let mut first_band = Vec::new();
    for ((a, clients), runs) in &by_point {
        if a == "swarm" {
            let w: Vec<f64> = runs.iter().map(|r| r.first_client).collect();
            first_band.push(w.iter().fold((f64::MAX, f64::MIN), |(l, h), x| (l.min(*x), h.max(*x))));
            first_points.push((*clients as f64, median(w)));
        }
    }
    let middle = &series[1];
    let last = middle.points.len() - 1;
    let mut middle_labels: Vec<Label> =
        (0..last).map(|i| Label::above(i, format!("{} s", secs(middle.points[i].1)))).collect();
    middle_labels.push(Label::right(last, format!("{} s", secs(middle.points[last].1))));
    let close_up = LineChart {
        title: "With sharing, up close: the first client to arrive gets no help, the rest do".to_string(),
        subtitle: vec![
            "The swarm's runs from the chart above, on their own scale. The first client to arrive finds nobody"
                .to_string(),
            "to share with and fetches everything from the far origin, like a client alone.".to_string(),
            format!("Lines: middle of {usual} runs. Shading: lowest to highest run."),
            DERIVED[0].to_string(),
            DERIVED[1].to_string(),
        ],
        x_title: "Number of clients".to_string(),
        y_title: "Seconds waiting for 22 answers".to_string(),
        x_ticks: ticks.clone(),
        x_log: true,
        y_max: None,
        y_format: whole,
        series: vec![
            Series {
                name: "First client to arrive".to_string(),
                color: AQUA,
                labels: vec![Label::right(last, format!("{} s", secs(first_points[last].1)))],
                points: first_points,
                band: first_band,
            },
            Series {
                name: "Middle client".to_string(),
                color: VIOLET,
                points: middle.points.clone(),
                band: middle.band.clone(),
                labels: middle_labels,
            },
        ],
        reference: None,
        right_pad: 64.0,
        width: 760.0,
        height: 508.0,
    };
    let chart = LineChart {
        title,
        subtitle,
        x_title: "Number of clients".to_string(),
        y_title: "Seconds waiting for 22 answers".to_string(),
        x_ticks: ticks,
        x_log: true,
        y_max: None,
        y_format: whole,
        series,
        reference: None,
        right_pad: 64.0,
        width: 760.0,
        height: 508.0,
    };
    if let Some(folder) = Path::new(&out).parent() {
        fs::create_dir_all(folder).expect("charts folder");
    }
    fs::write(&out, chart.to_svg()).expect("chart written");
    println!("wrote {out}");
    let beside = out.strip_suffix(".svg").unwrap_or(&out).to_string() + "_swarm.svg";
    fs::write(&beside, close_up.to_svg()).expect("chart written");
    println!("wrote {beside}");
}
