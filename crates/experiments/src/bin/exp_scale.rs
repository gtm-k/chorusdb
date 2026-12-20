//! Scale test: what happens past 50 clients, and what the two central
//! machines (origin and coordinator) have to do as the swarm grows.
//!
//! ```text
//! exp_scale [run|charts|all] [--ns 1,2,5] [--seeds N] [--arms a,b] [--only a,b]
//!           [--one-seed-above N] [--baseline-max N] [--threads N]
//!           [--out results/exp_scale] [--charts docs/charts] [--dump DIR]
//!           [--report-within-ms N]
//! ```
//!
//! `--report-within-ms N` overrides, for trial runs of the batched arm, how
//! long a client may leave a chunk unreported (0: once per question).
//!
//! `--dump DIR` also writes every query of every run to
//! `DIR/<setting>_<arm>_<clients>_<seed>.csv` (large; for looking into one
//! run, not for keeping).
//!
//! Same table, query mix, clients and seeds as experiment A, so every run
//! here with 50 clients or fewer repeats a run of experiment A exactly.
//! Counts above `--one-seed-above` (default 200) run one seed only.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Instant;

use chorusdb_engine::datagen::generate_sales;
use chorusdb_experiments::chart::{thousands, Label, LineChart, RefLine, Series, GREEN, ORANGE, VIOLET, YELLOW};
use chorusdb_experiments::scenario::{quantile, query_mix, run, Arm, Params, TABLE};
use chorusdb_net::sim::NodeSpec;
use chorusdb_net::{Micros, MILLI};
use chorusdb_node::client::Announce;

const CLIENT_COUNTS: [usize; 9] = [1, 2, 5, 10, 20, 50, 100, 200, 500];
/// The first two swarm arms differ only in where a client asks first; both
/// drop the least recently used chunks when a cache is full. The last is
/// the soonest-source swarm with one directory report per question.
const ARMS: [Arm; 4] = [Arm::Baseline, Arm::SwarmLru, Arm::SwarmSoonest, Arm::SwarmSoonestBatched];
const MIX_TEMPLATES: usize = 40;
const MIX_SEED: u64 = 7;

/// One setting: a name and how it differs from the headline of experiment A.
struct Setting {
    key: &'static str,
    what: &'static str,
    apply: fn(&mut Params),
}

const SETTINGS: [Setting; 2] = [
    Setting {
        key: "headline",
        what: "cache 10% of table, origin 100 Mbit/s 10 ms away, clients 20 up / 100 down Mbit/s",
        apply: |_| {},
    },
    Setting {
        key: "near_peers",
        what: "origin 100 ms away, clients next to each other (1 Gbit/s both ways, 1 to 3 ms)",
        apply: |p| {
            p.origin = NodeSpec::mbit(100, 1000, 100, 1000);
            p.client_up_mbit = 1000;
            p.client_down_mbit = 1000;
            p.client_latency_ms = (1, 3);
        },
    },
];

/// What one run produced.
#[derive(Clone, Debug)]
struct Row {
    setting: String,
    arm: Arm,
    clients: usize,
    seed: u64,
    queries: usize,
    median_ms: f64,
    mean_ms: f64,
    p90_ms: f64,
    local_share: f64,
    origin_bytes: u64,
    peer_bytes: u64,
    /// Virtual seconds from the first join to the last event.
    duration_s: f64,
    /// Messages the coordinator received.
    coord_msgs: u64,
    /// Bytes the coordinator received and sent.
    coord_in: u64,
    coord_out: u64,
    /// (chunk, holder) pairs in the directory at the end.
    directory_pairs: u64,
    /// Chunk names looked up, and how many of them some client held.
    looked_up: u64,
    with_holder: u64,
    /// The coordinator's received messages by kind, `Kind=n;Kind=n`.
    kinds: String,
}

const HEADER: &str = "setting,arm,clients,seed,queries,median_ms,mean_ms,p90_ms,local_share,origin_bytes,peer_bytes,duration_s,coordinator_msgs,coordinator_bytes_in,coordinator_bytes_out,directory_pairs,names_looked_up,names_with_holder,coordinator_msgs_by_kind";

fn row_line(r: &Row) -> String {
    format!(
        "{},{},{},{},{},{:.3},{:.3},{:.3},{:.4},{},{},{:.3},{},{},{},{},{},{},{}",
        r.setting,
        r.arm.key(),
        r.clients,
        r.seed,
        r.queries,
        r.median_ms,
        r.mean_ms,
        r.p90_ms,
        r.local_share,
        r.origin_bytes,
        r.peer_bytes,
        r.duration_s,
        r.coord_msgs,
        r.coord_in,
        r.coord_out,
        r.directory_pairs,
        r.looked_up,
        r.with_holder,
        r.kinds
    )
}

fn parse_row(line: &str) -> Option<Row> {
    let f: Vec<&str> = line.split(',').collect();
    if f.len() != 19 {
        return None;
    }
    Some(Row {
        setting: f[0].to_string(),
        arm: Arm::from_key(f[1])?,
        clients: f[2].parse().ok()?,
        seed: f[3].parse().ok()?,
        queries: f[4].parse().ok()?,
        median_ms: f[5].parse().ok()?,
        mean_ms: f[6].parse().ok()?,
        p90_ms: f[7].parse().ok()?,
        local_share: f[8].parse().ok()?,
        origin_bytes: f[9].parse().ok()?,
        peer_bytes: f[10].parse().ok()?,
        duration_s: f[11].parse().ok()?,
        coord_msgs: f[12].parse().ok()?,
        coord_in: f[13].parse().ok()?,
        coord_out: f[14].parse().ok()?,
        directory_pairs: f[15].parse().ok()?,
        looked_up: f[16].parse().ok()?,
        with_holder: f[17].parse().ok()?,
        kinds: f[18].to_string(),
    })
}

struct Args {
    mode: String,
    only: Option<Vec<String>>,
    seeds: u64,
    one_seed_above: usize,
    baseline_max: usize,
    counts: Vec<usize>,
    threads: usize,
    arms: Vec<Arm>,
    out: PathBuf,
    charts: PathBuf,
    dump: Option<PathBuf>,
    report_within_ms: Option<u64>,
}

fn parse_args() -> Args {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let mut a = Args {
        mode: "all".to_string(),
        only: None,
        seeds: 3,
        one_seed_above: 200,
        baseline_max: usize::MAX,
        counts: CLIENT_COUNTS.to_vec(),
        threads: std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1),
        arms: ARMS.to_vec(),
        out: PathBuf::from("results/exp_scale"),
        charts: PathBuf::from("docs/charts"),
        dump: None,
        report_within_ms: None,
    };
    let mut i = 0;
    while i < argv.len() {
        let value = |i: usize| argv.get(i + 1).unwrap_or_else(|| panic!("{} needs a value", argv[i])).clone();
        match argv[i].as_str() {
            "run" | "charts" | "all" => a.mode = argv[i].clone(),
            "--only" => {
                a.only = Some(value(i).split(',').map(str::to_string).collect());
                i += 1;
            }
            "--seeds" => {
                a.seeds = value(i).parse().expect("--seeds N");
                i += 1;
            }
            "--one-seed-above" => {
                a.one_seed_above = value(i).parse().expect("--one-seed-above N");
                i += 1;
            }
            "--baseline-max" => {
                a.baseline_max = value(i).parse().expect("--baseline-max N");
                i += 1;
            }
            "--ns" => {
                a.counts = value(i).split(',').map(|x| x.parse().expect("--ns 1,2,5")).collect();
                i += 1;
            }
            "--threads" => {
                a.threads = value(i).parse().expect("--threads N");
                i += 1;
            }
            "--arms" => {
                a.arms = value(i).split(',').map(|k| Arm::from_key(k).expect("--arms: unknown arm")).collect();
                i += 1;
            }
            "--out" => {
                a.out = PathBuf::from(value(i));
                i += 1;
            }
            "--charts" => {
                a.charts = PathBuf::from(value(i));
                i += 1;
            }
            "--dump" => {
                a.dump = Some(PathBuf::from(value(i)));
                i += 1;
            }
            "--report-within-ms" => {
                a.report_within_ms = Some(value(i).parse().expect("--report-within-ms N (0: once per question)"));
                i += 1;
            }
            other => panic!("unknown argument {other}"),
        }
        i += 1;
    }
    a
}

fn main() {
    let args = parse_args();
    if args.mode != "charts" {
        simulate(&args);
    }
    let rows = load(&args.out);
    if args.mode != "run" {
        draw(&args.charts, &rows);
    }
}

/// Run the requested points and merge them into `<out>/<setting>.csv`.
///
/// Points already in the file and not run this time are kept, so the large
/// swarms can be run separately from the small ones.
fn simulate(args: &Args) {
    let started = Instant::now();
    let dataset = generate_sales(&TABLE);
    let table_bytes = dataset.chunk_bytes();
    let mix = query_mix(TABLE.days, MIX_TEMPLATES, MIX_SEED);

    let chosen: Vec<&Setting> =
        SETTINGS.iter().filter(|s| args.only.as_ref().is_none_or(|only| only.iter().any(|k| k == s.key))).collect();
    assert!(!chosen.is_empty(), "no such setting");

    struct Job<'a> {
        setting: &'a Setting,
        arm: Arm,
        clients: usize,
        seed: u64,
    }
    let mut jobs = Vec::new();
    for &setting in &chosen {
        for &arm in &args.arms {
            for &clients in &args.counts {
                if arm == Arm::Baseline && clients > args.baseline_max {
                    continue;
                }
                let seeds = if clients > args.one_seed_above { 1 } else { args.seeds };
                for seed in 1..=seeds {
                    jobs.push(Job { setting, arm, clients, seed });
                }
            }
        }
    }
    // Largest first, so the threads finish at about the same time.
    jobs.sort_by_key(|job| std::cmp::Reverse(job.clients));
    eprintln!("{} runs on {} threads", jobs.len(), args.threads);

    let next = AtomicUsize::new(0);
    let done = AtomicUsize::new(0);
    let results: Mutex<Vec<Row>> = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..args.threads.max(1) {
            scope.spawn(|| loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                let Some(job) = jobs.get(i) else { break };
                let began = Instant::now();
                let mut p = Params::experiment_a(job.clients, job.arm, table_bytes, job.seed);
                (job.setting.apply)(&mut p);
                if let (Arm::SwarmSoonestBatched, Some(ms)) = (job.arm, args.report_within_ms) {
                    let within = if ms == 0 { Micros::MAX } else { ms * MILLI };
                    p.tuning.announce = Announce::Batched { within };
                }
                let r = run(&dataset, &mix, &p);
                assert!(
                    r.errors.is_empty(),
                    "{} {} n={} seed={}: {:?}",
                    job.setting.key,
                    job.arm.key(),
                    job.clients,
                    job.seed,
                    &r.errors[..r.errors.len().min(3)]
                );
                if let Some(dir) = &args.dump {
                    let mut text = String::from(
                        "client,seq,template,start_us,latency_us,chunks_needed,chunks_fetched,bytes_from_origin,bytes_from_peers\n",
                    );
                    for q in &r.queries {
                        text.push_str(&format!(
                            "{},{},{},{},{},{},{},{},{}\n",
                            q.client,
                            q.seq,
                            q.template,
                            q.start,
                            q.end - q.start,
                            q.chunks_needed,
                            q.chunks_fetched,
                            q.bytes_from_origin,
                            q.bytes_from_peers
                        ));
                    }
                    fs::create_dir_all(dir).expect("create dump directory");
                    let name = format!("{}_{}_{}_{}.csv", job.setting.key, job.arm.key(), job.clients, job.seed);
                    fs::write(dir.join(name), text).expect("write dump");
                }
                let mut lat: Vec<u64> = r.queries.iter().map(|q| q.end - q.start).collect();
                lat.sort_unstable();
                let n = lat.len().max(1);
                let kinds: Vec<String> = r.coordinator.received.iter().map(|(k, v)| format!("{k}={v}")).collect();
                let row = Row {
                    setting: job.setting.key.to_string(),
                    arm: job.arm,
                    clients: job.clients,
                    seed: job.seed,
                    queries: lat.len(),
                    median_ms: quantile(&lat, 0.5) as f64 / 1000.0,
                    mean_ms: lat.iter().sum::<u64>() as f64 / n as f64 / 1000.0,
                    p90_ms: quantile(&lat, 0.9) as f64 / 1000.0,
                    local_share: r.queries.iter().filter(|q| q.chunks_fetched == 0).count() as f64 / n as f64,
                    origin_bytes: r.clients.iter().map(|c| c.bytes_from_origin).sum(),
                    peer_bytes: r.clients.iter().map(|c| c.bytes_from_peers).sum(),
                    duration_s: r.end as f64 / 1e6,
                    coord_msgs: r.coordinator.received.values().sum(),
                    coord_in: r.coordinator_traffic.recv_bytes,
                    coord_out: r.coordinator_traffic.sent_bytes,
                    directory_pairs: r.coordinator.directory_pairs,
                    looked_up: r.coordinator.names_looked_up,
                    with_holder: r.coordinator.names_with_holder,
                    kinds: kinds.join(";"),
                };
                results.lock().unwrap().push(row);
                let k = done.fetch_add(1, Ordering::Relaxed) + 1;
                eprintln!(
                    "  {k}/{}: {} {} n={} seed={} took {:.0}s (total {:.0}s)",
                    jobs.len(),
                    job.setting.key,
                    job.arm.key(),
                    job.clients,
                    job.seed,
                    began.elapsed().as_secs_f64(),
                    started.elapsed().as_secs_f64()
                );
            });
        }
    });

    // Merge with what is on disk: a point run now replaces the stored one.
    let mut merged: BTreeMap<(String, Arm, usize, u64), Row> = BTreeMap::new();
    for row in load(&args.out).into_iter().chain(results.into_inner().unwrap()) {
        merged.insert((row.setting.clone(), row.arm, row.clients, row.seed), row);
    }
    fs::create_dir_all(&args.out).expect("create output directory");
    for s in &SETTINGS {
        let rows: Vec<&Row> = merged.values().filter(|r| r.setting == s.key).collect();
        if rows.is_empty() {
            continue;
        }
        let mut text = format!("# {}\n{HEADER}\n", s.what);
        for row in rows {
            text.push_str(&row_line(row));
            text.push('\n');
        }
        fs::write(args.out.join(format!("{}.csv", s.key)), text).expect("write runs");
    }
    eprintln!("simulated in {:.0}s", started.elapsed().as_secs_f64());
}

fn load(out: &Path) -> Vec<Row> {
    let mut rows = Vec::new();
    for s in &SETTINGS {
        let Ok(text) = fs::read_to_string(out.join(format!("{}.csv", s.key))) else { continue };
        rows.extend(text.lines().filter_map(parse_row));
    }
    rows
}

/// The middle, lowest and highest value of `f` over the seeds of one point.
fn spread(rows: &[Row], setting: &str, arm: Arm, clients: usize, f: fn(&Row) -> f64) -> Option<(f64, f64, f64)> {
    let mut v: Vec<f64> =
        rows.iter().filter(|r| r.setting == setting && r.arm == arm && r.clients == clients).map(f).collect();
    if v.is_empty() {
        return None;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    Some((v[(v.len() - 1) / 2], v[0], v[v.len() - 1]))
}

fn counts_of(rows: &[Row], setting: &str) -> Vec<usize> {
    let mut counts: Vec<usize> = rows.iter().filter(|r| r.setting == setting).map(|r| r.clients).collect();
    counts.sort_unstable();
    counts.dedup();
    counts
}

fn line(
    rows: &[Row],
    setting: &str,
    arm: Arm,
    counts: &[usize],
    f: fn(&Row) -> f64,
    name: &str,
    color: &'static str,
) -> Series {
    let mut points = Vec::new();
    let mut band = Vec::new();
    for &n in counts {
        if let Some((mid, lo, hi)) = spread(rows, setting, arm, n, f) {
            points.push((n as f64, mid));
            band.push((lo, hi));
        }
    }
    Series { name: name.to_string(), color, points, band, labels: Vec::new() }
}

fn ms(v: f64) -> String {
    format!("{} ms", thousands(v))
}

fn one_decimal(v: f64) -> String {
    if v == 0.0 {
        "0".to_string()
    } else if v < 10.0 && (v * 10.0).round() % 10.0 != 0.0 {
        format!("{v:.1}")
    } else {
        thousands(v)
    }
}

fn frame(title: &str, subtitle: Vec<String>, y_title: &str, counts: &[usize], series: Vec<Series>) -> LineChart {
    LineChart {
        title: title.to_string(),
        subtitle,
        x_title: "Number of clients".to_string(),
        y_title: y_title.to_string(),
        x_ticks: counts.iter().map(|&n| n as f64).collect(),
        x_log: true,
        y_max: None,
        y_format: thousands,
        series,
        reference: None,
        right_pad: 92.0,
        width: 760.0,
        height: 460.0,
    }
}

fn save(dir: &Path, name: &str, chart: &LineChart) {
    fs::create_dir_all(dir).expect("create chart directory");
    let path = dir.join(name);
    fs::write(&path, chart.to_svg()).expect("write chart");
    eprintln!("wrote {}", path.display());
}

/// How the lines were made, for the subtitle.
fn how(rows: &[Row], setting: &str, arm: Arm, counts: &[usize]) -> String {
    let seeds = |n: usize| rows.iter().filter(|r| r.setting == setting && r.arm == arm && r.clients == n).count();
    let most = counts.iter().map(|&n| seeds(n)).max().unwrap_or(0);
    let single: Vec<String> = counts.iter().filter(|&&n| seeds(n) == 1 && most > 1).map(|n| n.to_string()).collect();
    let mut text = format!("Line: middle of {most} simulated runs");
    if !single.is_empty() {
        text.push_str(&format!(" (1 run at {} clients)", single.join(" and ")));
    }
    text.push_str(". Shading: lowest to highest run.");
    text
}

/// Draw the charts for whatever results are present.
fn draw(dir: &Path, rows: &[Row]) {
    let median: fn(&Row) -> f64 = |r| r.median_ms;
    const FIRST: &str = "Swarm, other clients first";
    const SOONEST: &str = "Swarm, soonest source";
    for (setting, file, title, place) in [
        (
            "headline",
            "exp_scale_headline.svg",
            "Up to 500 clients: origin nearby, clients on ordinary links",
            "Origin 10 ms away, clients upload at 20 Mbit/s. The baseline is left out: it is off the scale.",
        ),
        (
            "near_peers",
            "exp_scale_near_peers.svg",
            "Up to 500 clients: origin far away, clients next to each other",
            "Origin 100 ms away, clients 1 to 3 ms apart on 1 Gbit/s links. The baseline is left out.",
        ),
    ] {
        let counts = counts_of(rows, setting);
        if counts.len() < 2 {
            continue;
        }
        let mut first = line(rows, setting, Arm::SwarmLru, &counts, median, FIRST, YELLOW);
        let mut soonest = line(rows, setting, Arm::SwarmSoonest, &counts, median, SOONEST, VIOLET);
        if soonest.points.len() < 2 || first.points.len() < 2 {
            continue;
        }
        let (fe, se) = (first.points.len() - 1, soonest.points.len() - 1);
        let top = soonest.points.iter().chain(&first.points).fold(0.0f64, |m, p| m.max(p.1));
        // Keep the two end labels from sitting on each other.
        let close = (soonest.points[se].1 - first.points[fe].1).abs() < top * 0.06;
        let shift = if close { 8.0 } else { 0.0 };
        let (ds, df) = if soonest.points[se].1 >= first.points[fe].1 { (-shift, shift) } else { (shift, -shift) };
        soonest.labels.push(Label::right(se, ms(soonest.points[se].1)).nudge(0.0, ds));
        first.labels.push(Label::right(fe, ms(first.points[fe].1)).nudge(0.0, df));
        let alone = spread(rows, setting, Arm::Baseline, counts[0], median).map(|m| m.0);
        let mut chart = frame(
            title,
            vec![place.to_string(), format!("{} Lower is faster.", how(rows, setting, Arm::SwarmSoonest, &counts))],
            "Median query time, milliseconds",
            &counts,
            vec![first, soonest],
        );
        if let (Some(y), 1) = (alone, counts[0]) {
            chart.reference = Some(RefLine { y, text: format!("One client alone, no swarm: {}", ms(y)) });
        }
        save(dir, file, &chart);
    }

    let h = "headline";
    let counts = counts_of(rows, h);
    if counts.len() < 2 {
        return;
    }

    // What the origin has to send for each client, as the swarm grows.
    let per_client: fn(&Row) -> f64 = |r| r.origin_bytes as f64 / 1e6 / r.clients as f64;
    let mut base = line(rows, h, Arm::Baseline, &counts, per_client, "Origin only (baseline)", ORANGE);
    let mut soonest = line(rows, h, Arm::SwarmSoonest, &counts, per_client, SOONEST, VIOLET);
    if base.points.len() >= 2 && soonest.points.len() >= 2 {
        for s in [&mut base, &mut soonest] {
            let end = s.points.len() - 1;
            s.labels.push(Label::right(end, format!("{} MB", one_decimal(s.points[end].1))));
        }
        let mut chart = frame(
            "Data the origin sends for each client",
            vec![
                "Megabytes from the origin per client over a whole run (200 queries each).".to_string(),
                format!("The baseline was run up to {} clients.", base.points.last().map_or(0.0, |p| p.0)),
                how(rows, h, Arm::SwarmSoonest, &counts),
            ],
            "Megabytes per client",
            &counts,
            vec![base, soonest],
        );
        chart.y_format = one_decimal;
        save(dir, "exp_scale_origin_per_client.svg", &chart);
    }

    // What the coordinator has to handle each second.
    let per_second: fn(&Row) -> f64 = |r| r.coord_msgs as f64 / r.duration_s;
    let mut each = line(rows, h, Arm::SwarmSoonest, &counts, per_second, "One message for every chunk", VIOLET);
    let mut batched = line(rows, h, Arm::SwarmSoonestBatched, &counts, per_second, "Reports in batches", GREEN);
    if each.points.len() >= 2 && batched.points.len() >= 2 {
        for s in [&mut each, &mut batched] {
            let end = s.points.len() - 1;
            s.labels.push(Label::right(end, thousands(s.points[end].1)));
        }
        let mut chart = frame(
            "Messages the coordinator handles each second",
            vec![
                "Every message is small: who holds this chunk, I now hold these chunks, what is the newest head."
                    .to_string(),
                "Two ways for a client to tell the directory what it holds. Batches: when a question ends,".to_string(),
                "and at least every 100 ms while one runs. Same swarm otherwise.".to_string(),
                how(rows, h, Arm::SwarmSoonestBatched, &counts),
            ],
            "Messages per second",
            &counts,
            vec![each, batched],
        );
        // Straight spacing: the point is that this grows in step with the clients.
        chart.x_log = false;
        chart.x_ticks = counts.iter().copied().filter(|&n| n >= 100 || n == 1).map(|n| n as f64).collect();
        save(dir, "exp_scale_coordinator.svg", &chart);
    }
}
