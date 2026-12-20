//! Experiment A: does query time fall or rise as clients join?
//!
//! ```text
//! exp_a [run|charts|all] [--only a,b] [--arms a,b] [--seeds N] [--ns 1,2,5]
//!       [--threads N] [--out results/exp_a] [--charts docs/charts]
//! ```
//!
//! `run` simulates every setting and writes one CSV per setting plus
//! `summary.csv`; `charts` redraws the SVG charts from those files; `all`
//! (the default) does both. Every run is deterministic, so the files can be
//! regenerated exactly.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Instant;

use chorusdb_engine::datagen::generate_sales;
use chorusdb_experiments::chart::{thousands, Label, LineChart, RefLine, Series, AQUA, BLUE, ORANGE, VIOLET, YELLOW};
use chorusdb_experiments::scenario::{query_mix, run, summarize, Arm, Params, Summary, TABLE};
use chorusdb_net::sim::NodeSpec;
use chorusdb_net::MILLI;
use chorusdb_node::cache::EvictionPolicy;

const CLIENT_COUNTS: [usize; 6] = [1, 2, 5, 10, 20, 50];
const MIX_TEMPLATES: usize = 40;
const MIX_SEED: u64 = 7;

/// One setting of the experiment: the headline or a variation of it.
struct Variant {
    key: &'static str,
    what: &'static str,
    arms: &'static [Arm],
    seeds: u64,
    apply: fn(&mut Params, u64),
}

fn variants() -> Vec<Variant> {
    // The five systems of the three runs. (`Arm::ALL` has more: variants
    // measured by other experiments.)
    const FIVE: &[Arm] = &[Arm::Baseline, Arm::Swarm, Arm::SwarmLru, Arm::SwarmRevised, Arm::SwarmSoonest];
    const MAIN: &[Arm] = &[Arm::Baseline, Arm::Swarm, Arm::SwarmRevised, Arm::SwarmSoonest];
    const SWARMS: &[Arm] = &[Arm::Swarm, Arm::SwarmLru];
    const REVISED: &[Arm] = &[Arm::SwarmRevised];
    vec![
        Variant {
            key: "headline",
            what: "cache 10% of table, origin 100 Mbit/s, clients 20 up / 100 down Mbit/s, joins spread over 30 s",
            arms: FIVE,
            seeds: 5,
            apply: |_, _| {},
        },
        Variant {
            key: "roomy_cache",
            what: "as headline, but each cache holds 25% of the table",
            arms: MAIN,
            seeds: 3,
            apply: |p, table| p.tuning.budget_bytes = table / 4,
        },
        Variant {
            key: "origin_200",
            what: "as headline, but the origin uploads at 200 Mbit/s",
            arms: MAIN,
            seeds: 3,
            apply: |p, _| p.origin = NodeSpec::mbit(200, 1000, 10, 1000),
        },
        Variant {
            key: "origin_50",
            what: "as headline, but the origin uploads at 50 Mbit/s",
            arms: MAIN,
            seeds: 3,
            apply: |p, _| p.origin = NodeSpec::mbit(50, 1000, 10, 1000),
        },
        Variant {
            key: "fast_uplink",
            what: "as headline, but clients upload at 100 Mbit/s (as fast as the origin)",
            arms: FIVE,
            seeds: 3,
            apply: |p, _| p.client_up_mbit = 100,
        },
        Variant {
            key: "per_peer_6",
            what: "as headline, but a client may run all 6 of its transfers against one peer (instead of 2)",
            arms: SWARMS,
            seeds: 3,
            apply: |p, _| p.tuning.max_per_peer = 6,
        },
        Variant {
            key: "fast_uplink_per_peer_6",
            what: "clients upload at 100 Mbit/s and may run all 6 transfers against one peer",
            arms: SWARMS,
            seeds: 3,
            apply: |p, _| {
                p.client_up_mbit = 100;
                p.tuning.max_per_peer = 6;
            },
        },
        Variant {
            key: "flash_crowd",
            what: "as headline, but every client joins at the same instant",
            arms: MAIN,
            seeds: 3,
            apply: |p, _| p.ramp = 0,
        },
        Variant {
            key: "far_origin",
            what: "as headline, but the origin is far away (100 ms instead of 10 ms)",
            arms: FIVE,
            seeds: 3,
            apply: |p, _| p.origin = NodeSpec::mbit(100, 1000, 100, 1000),
        },
        Variant {
            key: "near_peers",
            what: "the origin is far away (100 ms) and clients sit next to each other (1 Gbit/s both ways, 1 to 3 ms)",
            arms: FIVE,
            seeds: 3,
            apply: |p, _| {
                p.origin = NodeSpec::mbit(100, 1000, 100, 1000);
                p.client_up_mbit = 1000;
                p.client_down_mbit = 1000;
                p.client_latency_ms = (1, 3);
            },
        },
        Variant {
            key: "busy_30",
            what: "as headline, but the origin says busy once 30 ms of sending is queued (instead of 60)",
            arms: REVISED,
            seeds: 3,
            apply: |p, _| p.origin_busy_after = 30 * MILLI,
        },
        Variant {
            key: "busy_200",
            what: "as headline, but the origin says busy once 200 ms of sending is queued (instead of 60)",
            arms: REVISED,
            seeds: 3,
            apply: |p, _| p.origin_busy_after = 200 * MILLI,
        },
        Variant {
            key: "revised_briefed_eviction",
            what: "as headline, but the revised swarm keeps the briefed eviction rule (well-replicated chunks first)",
            arms: REVISED,
            seeds: 3,
            apply: |p, _| p.tuning.eviction = EvictionPolicy::ReplicationFirst,
        },
        Variant {
            key: "parallel_16",
            what: "as headline, but a client runs up to 16 transfers at once (instead of 6)",
            arms: &[Arm::Baseline, Arm::SwarmRevised, Arm::SwarmSoonest],
            seeds: 3,
            apply: |p, _| p.tuning.max_parallel = 16,
        },
    ]
}

/// The result of one run.
#[derive(Clone, Debug)]
struct Row {
    variant: String,
    arm: Arm,
    clients: usize,
    seed: u64,
    s: Summary,
}

const RUN_HEADER: &str = "variant,arm,clients,seed,queries,median_ms,mean_ms,p90_ms,p99_ms,local_share,origin_bytes,peer_bytes,needed_bytes,evicted_bytes,duration_s,coordinator_msgs";

fn row_line(r: &Row) -> String {
    let s = &r.s;
    format!(
        "{},{},{},{},{},{:.3},{:.3},{:.3},{:.3},{:.4},{},{},{},{},{:.3},{}",
        r.variant,
        r.arm.key(),
        r.clients,
        r.seed,
        s.queries,
        s.median_ms,
        s.mean_ms,
        s.p90_ms,
        s.p99_ms,
        s.local_share,
        s.origin_bytes,
        s.peer_bytes,
        s.needed_bytes,
        s.evicted_bytes,
        s.duration_s,
        s.coordinator_msgs
    )
}

fn parse_row(line: &str) -> Option<Row> {
    let f: Vec<&str> = line.split(',').collect();
    if f.len() != 16 {
        return None;
    }
    Some(Row {
        variant: f[0].to_string(),
        arm: Arm::from_key(f[1])?,
        clients: f[2].parse().ok()?,
        seed: f[3].parse().ok()?,
        s: Summary {
            queries: f[4].parse().ok()?,
            median_ms: f[5].parse().ok()?,
            mean_ms: f[6].parse().ok()?,
            p90_ms: f[7].parse().ok()?,
            p99_ms: f[8].parse().ok()?,
            local_share: f[9].parse().ok()?,
            origin_bytes: f[10].parse().ok()?,
            peer_bytes: f[11].parse().ok()?,
            needed_bytes: f[12].parse().ok()?,
            evicted_bytes: f[13].parse().ok()?,
            duration_s: f[14].parse().ok()?,
            coordinator_msgs: f[15].parse().ok()?,
        },
    })
}

struct Args {
    mode: String,
    only: Option<Vec<String>>,
    seeds: Option<u64>,
    counts: Vec<usize>,
    threads: usize,
    arms: Option<Vec<Arm>>,
    out: PathBuf,
    charts: PathBuf,
}

fn parse_args() -> Args {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let mut a = Args {
        mode: "all".to_string(),
        only: None,
        seeds: None,
        counts: CLIENT_COUNTS.to_vec(),
        threads: std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1),
        arms: None,
        out: PathBuf::from("results/exp_a"),
        charts: PathBuf::from("docs/charts"),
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
                a.seeds = Some(value(i).parse().expect("--seeds N"));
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
                a.arms = Some(value(i).split(',').map(|k| Arm::from_key(k).expect("--arms: unknown arm")).collect());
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
    write_summary(&args.out, &rows);
    if args.mode != "run" {
        draw(&args.charts, &rows);
    }
}

/// Run every requested setting and write `<out>/<variant>.csv`.
fn simulate(args: &Args) {
    let started = Instant::now();
    let dataset = generate_sales(&TABLE);
    let table_bytes = dataset.chunk_bytes();
    let mix = query_mix(TABLE.days, MIX_TEMPLATES, MIX_SEED);
    eprintln!(
        "table: {} rows, {} chunks, {:.1} MB; {} query templates",
        dataset.manifest.total_rows(),
        dataset.chunks.len(),
        table_bytes as f64 / 1e6,
        mix.templates.len()
    );

    let all = variants();
    let chosen: Vec<&Variant> =
        all.iter().filter(|v| args.only.as_ref().is_none_or(|only| only.iter().any(|k| k == v.key))).collect();
    assert!(!chosen.is_empty(), "no such setting");

    struct Job<'a> {
        variant: &'a Variant,
        arm: Arm,
        clients: usize,
        seed: u64,
    }
    let mut jobs = Vec::new();
    for &v in &chosen {
        for seed in 1..=args.seeds.unwrap_or(v.seeds) {
            for &arm in v.arms {
                if args.arms.as_ref().is_some_and(|only| !only.contains(&arm)) {
                    continue;
                }
                for &clients in &args.counts {
                    jobs.push(Job { variant: v, arm, clients, seed });
                }
            }
        }
    }
    // Largest first, so the threads finish at about the same time.
    jobs.sort_by_key(|job| std::cmp::Reverse(job.clients));
    eprintln!("{} runs on {} threads", jobs.len(), args.threads);

    let next = AtomicUsize::new(0);
    let done = AtomicUsize::new(0);
    let results: Mutex<Vec<(Row, String)>> = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..args.threads.max(1) {
            scope.spawn(|| loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                let Some(job) = jobs.get(i) else { break };
                let mut p = Params::experiment_a(job.clients, job.arm, table_bytes, job.seed);
                (job.variant.apply)(&mut p, table_bytes);
                let r = run(&dataset, &mix, &p);
                assert!(
                    r.errors.is_empty(),
                    "{} {} n={} seed={}: {:?}",
                    job.variant.key,
                    job.arm.key(),
                    job.clients,
                    job.seed,
                    &r.errors[..r.errors.len().min(3)]
                );
                let row = Row {
                    variant: job.variant.key.to_string(),
                    arm: job.arm,
                    clients: job.clients,
                    seed: job.seed,
                    s: summarize(&r),
                };
                // Per-query records are kept for the headline setting only.
                let mut detail = String::new();
                if job.variant.key == "headline" {
                    for q in &r.queries {
                        let _ = writeln!(
                            detail,
                            "{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
                            job.arm.key(),
                            job.clients,
                            job.seed,
                            q.client,
                            q.seq,
                            q.template,
                            q.start,
                            q.end - q.start,
                            q.version,
                            q.chunks_needed,
                            q.chunks_fetched,
                            q.bytes_needed,
                            q.bytes_from_origin,
                            q.bytes_from_peers
                        );
                    }
                }
                results.lock().unwrap().push((row, detail));
                let k = done.fetch_add(1, Ordering::Relaxed) + 1;
                if k.is_multiple_of(20) || k == jobs.len() {
                    eprintln!("  {k}/{} runs, {:.0}s", jobs.len(), started.elapsed().as_secs_f64());
                }
            });
        }
    });

    let mut results = results.into_inner().unwrap();
    results.sort_by(|a, b| {
        (&a.0.variant, a.0.arm, a.0.clients, a.0.seed).cmp(&(&b.0.variant, b.0.arm, b.0.clients, b.0.seed))
    });
    fs::create_dir_all(&args.out).expect("create output directory");
    for v in &chosen {
        let mut text = format!("# {}\n{RUN_HEADER}\n", v.what);
        for (row, _) in results.iter().filter(|(r, _)| r.variant == v.key) {
            text.push_str(&row_line(row));
            text.push('\n');
        }
        fs::write(args.out.join(format!("{}.csv", v.key)), text).expect("write runs");
    }
    if chosen.iter().any(|v| v.key == "headline") {
        let mut text = String::from(
            "arm,clients,seed,client,seq,template,start_us,latency_us,version,chunks_needed,chunks_fetched,bytes_needed,bytes_from_origin,bytes_from_peers\n",
        );
        for (_, detail) in &results {
            text.push_str(detail);
        }
        fs::write(args.out.join("headline_queries.csv"), text).expect("write per-query records");
    }
    eprintln!("simulated in {:.0}s", started.elapsed().as_secs_f64());
}

/// Read every `<out>/<variant>.csv` that exists.
fn load(out: &Path) -> Vec<Row> {
    let mut rows = Vec::new();
    for v in variants() {
        let Ok(text) = fs::read_to_string(out.join(format!("{}.csv", v.key))) else { continue };
        rows.extend(text.lines().filter_map(parse_row));
    }
    rows
}

/// The middle, lowest and highest value of `f` over the seeds of one point.
fn spread(rows: &[Row], variant: &str, arm: Arm, clients: usize, f: fn(&Summary) -> f64) -> Option<(f64, f64, f64)> {
    let mut v: Vec<f64> =
        rows.iter().filter(|r| r.variant == variant && r.arm == arm && r.clients == clients).map(|r| f(&r.s)).collect();
    if v.is_empty() {
        return None;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    // Lower middle for an even count: always a value some run produced.
    Some((v[(v.len() - 1) / 2], v[0], v[v.len() - 1]))
}

fn write_summary(out: &Path, rows: &[Row]) {
    let mut text = String::from(
        "variant,arm,clients,seeds,median_ms,median_ms_min,median_ms_max,mean_ms,p90_ms,p99_ms,local_share,origin_mb,peer_mb,coordinator_msgs\n",
    );
    let mut points: BTreeMap<(String, Arm, usize), u64> = BTreeMap::new();
    for r in rows {
        *points.entry((r.variant.clone(), r.arm, r.clients)).or_default() += 1;
    }
    for v in variants() {
        for (key, seeds) in points.iter().filter(|(k, _)| k.0 == v.key) {
            let (_, arm, n) = (&key.0, key.1, key.2);
            let mid = |f: fn(&Summary) -> f64| spread(rows, v.key, arm, n, f).unwrap();
            let med = mid(|s| s.median_ms);
            let _ = writeln!(
                text,
                "{},{},{},{},{:.1},{:.1},{:.1},{:.1},{:.1},{:.1},{:.3},{:.1},{:.1},{:.0}",
                v.key,
                arm.key(),
                n,
                seeds,
                med.0,
                med.1,
                med.2,
                mid(|s| s.mean_ms).0,
                mid(|s| s.p90_ms).0,
                mid(|s| s.p99_ms).0,
                mid(|s| s.local_share).0,
                mid(|s| s.origin_bytes as f64 / 1e6).0,
                mid(|s| s.peer_bytes as f64 / 1e6).0,
                mid(|s| s.coordinator_msgs as f64).0,
            );
        }
    }
    if !rows.is_empty() {
        fs::create_dir_all(out).expect("create output directory");
        fs::write(out.join("summary.csv"), text).expect("write summary");
    }
}

fn arm_name(arm: Arm) -> &'static str {
    match arm {
        Arm::Baseline => "Origin only (baseline)",
        Arm::Swarm => "Swarm, as briefed",
        Arm::SwarmLru => "Swarm, least-recently-used eviction",
        Arm::SwarmRevised => "Swarm, revised",
        Arm::SwarmSoonest => "Swarm, soonest source",
        Arm::SwarmSoonestBatched => "Swarm, soonest source, one report per question",
    }
}

fn arm_colour(arm: Arm) -> &'static str {
    match arm {
        Arm::Baseline => ORANGE,
        Arm::Swarm => BLUE,
        Arm::SwarmLru => YELLOW,
        Arm::SwarmRevised => AQUA,
        // The batched variant is measured by the scale test and never drawn
        // here next to the plain soonest-source swarm.
        Arm::SwarmSoonest | Arm::SwarmSoonestBatched => VIOLET,
    }
}

/// One line: `f` against the number of clients for one arm of one setting.
fn line(rows: &[Row], variant: &str, arm: Arm, counts: &[usize], f: fn(&Summary) -> f64) -> Series {
    let mut points = Vec::new();
    let mut band = Vec::new();
    for &n in counts {
        if let Some((mid, lo, hi)) = spread(rows, variant, arm, n, f) {
            points.push((n as f64, mid));
            band.push((lo, hi));
        }
    }
    Series { name: arm_name(arm).to_string(), color: arm_colour(arm), points, band, labels: Vec::new() }
}

fn seeds_of(rows: &[Row], variant: &str) -> usize {
    let mut seeds: Vec<u64> = rows.iter().filter(|r| r.variant == variant).map(|r| r.seed).collect();
    seeds.sort_unstable();
    seeds.dedup();
    seeds.len()
}

fn counts_of(rows: &[Row], variant: &str) -> Vec<usize> {
    let mut counts: Vec<usize> = rows.iter().filter(|r| r.variant == variant).map(|r| r.clients).collect();
    counts.sort_unstable();
    counts.dedup();
    counts
}

/// Index of the last point and of the highest point of a line.
fn end_and_peak(s: &Series) -> (usize, usize) {
    let end = s.points.len() - 1;
    let peak = (0..=end).fold(0, |best, i| if s.points[i].1 > s.points[best].1 { i } else { best });
    (end, peak)
}

fn ms(v: f64) -> String {
    format!("{} ms", thousands(v))
}

fn gigabytes(v: f64) -> String {
    if v == 0.0 {
        "0".to_string()
    } else if v < 10.0 && v.fract() != 0.0 {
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

/// Draw the charts for whatever results are present.
fn draw(dir: &Path, rows: &[Row]) {
    let median: fn(&Summary) -> f64 = |s| s.median_ms;
    let h = "headline";
    let counts = counts_of(rows, h);
    if counts.len() < 2 {
        eprintln!("no headline results; nothing to draw");
        return;
    }
    let how = format!(
        "Line: middle of {} simulated runs. Shading: fastest to slowest run. Lower is faster.",
        seeds_of(rows, h)
    );
    // A value label at the right-hand end of a line.
    let label_end = |s: &mut Series, text: fn(f64) -> String| {
        let (end, _) = end_and_peak(s);
        s.labels.push(Label::right(end, text(s.points[end].1)));
    };
    // A value label on the highest point, unless that is an end.
    let label_peak = |s: &mut Series, above: bool| {
        let (end, peak) = end_and_peak(s);
        if peak != end && peak != 0 {
            let text = ms(s.points[peak].1);
            s.labels.push(if above { Label::above(peak, text) } else { Label::below(peak, text) });
        }
    };
    let have = |arm: Arm| line(rows, h, arm, &counts, median).points.len() == counts.len();
    let have_revised = have(Arm::SwarmRevised);

    // The deliverable chart for one version of the swarm: that swarm against
    // the baseline over the whole range.
    let whole_range = |arm: Arm, title: &str| {
        let mut base = line(rows, h, Arm::Baseline, &counts, median);
        let mut swarm = line(rows, h, arm, &counts, median);
        label_end(&mut base, ms);
        label_end(&mut swarm, ms);
        label_peak(&mut swarm, true);
        let (_, peak) = end_and_peak(&swarm);
        if peak + 1 == swarm.points.len() {
            // A line that only rises: show where it starts, too.
            swarm.labels.push(Label::above(0, ms(swarm.points[0].1)).nudge(8.0, -2.0));
        }
        frame(
            title,
            vec![
                "Both lines run the same clients and the same queries. In the swarm, clients also share chunks."
                    .to_string(),
                how.clone(),
            ],
            "Median query time, milliseconds",
            &counts,
            vec![base, swarm],
        )
    };

    // 1. The deliverable, for the current design.
    let have_soonest = have(Arm::SwarmSoonest);
    let current = if have_soonest {
        Arm::SwarmSoonest
    } else if have_revised {
        Arm::SwarmRevised
    } else {
        Arm::Swarm
    };
    save(dir, "exp_a_median.svg", &whole_range(current, "Median query time as clients join"));

    // 2. The same chart for the earlier designs, kept for the record.
    if have_revised {
        save(
            dir,
            "exp_a_briefed_median.svg",
            &whole_range(Arm::Swarm, "First run: median query time with the swarm as briefed"),
        );
    }
    if have_revised && have_soonest {
        save(
            dir,
            "exp_a_revised_median.svg",
            &whole_range(Arm::SwarmRevised, "Second run: median query time with the revised swarm"),
        );
    }

    // The three rules for which source a client asks, in one setting.
    // Same eviction rule in all three, so only the source rule differs.
    let rules = |variant: &str, counts: &[usize], title: &str, place: &str, how: &str| -> Option<LineChart> {
        let all = |arm: Arm| line(rows, variant, arm, counts, median).points.len() == counts.len();
        if !(all(Arm::SwarmLru) && all(Arm::SwarmRevised) && all(Arm::SwarmSoonest)) {
            return None;
        }
        let mut first = line(rows, variant, Arm::SwarmLru, counts, median);
        let mut idle = line(rows, variant, Arm::SwarmRevised, counts, median);
        let mut soonest = line(rows, variant, Arm::SwarmSoonest, counts, median);
        first.name = "Other clients first".to_string();
        idle.name = "Origin while it is idle".to_string();
        soonest.name = "Whichever source has been answering soonest".to_string();
        // End labels, spread so that close values do not sit on each other.
        let end = counts.len() - 1;
        let mut ends = [(first.points[end].1, 0usize), (idle.points[end].1, 1), (soonest.points[end].1, 2)];
        ends.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap());
        let top = [&first, &idle, &soonest].iter().flat_map(|s| s.points.iter()).fold(0.0f64, |m, p| m.max(p.1));
        let px = |v: f64| v / top * 290.0; // about the height of the plot
        let mut dy = [0.0f64; 3];
        for k in 1..3 {
            let gap = px(ends[k - 1].0) - dy[ends[k - 1].1] - px(ends[k].0);
            if gap < 14.0 {
                dy[ends[k].1] = 14.0 - gap;
            }
        }
        for (s, d) in [&mut first, &mut idle, &mut soonest].into_iter().zip(dy) {
            s.labels.push(Label::right(end, ms(s.points[end].1)).nudge(0.0, d));
        }
        let alone = spread(rows, variant, Arm::Baseline, counts[0], median).map(|m| m.0);
        let mut chart = frame(
            title,
            vec![place.to_string(), how.to_string()],
            "Median query time, milliseconds",
            counts,
            vec![first, idle, soonest],
        );
        if let (Some(y), 1) = (alone, counts[0]) {
            chart.reference = Some(RefLine { y, text: format!("One client alone, no swarm: {}", ms(y)) });
        }
        Some(chart)
    };
    if let Some(chart) = rules(
        h,
        &counts,
        "Three rules for which source to ask: origin nearby",
        "Origin 10 ms away, clients upload at 20 Mbit/s. Same clients and queries; the baseline is left out.",
        &how,
    ) {
        save(dir, "exp_a_rules.svg", &chart);
    }

    // 3. Close-up of the small swarms, where the first design was the slower one.
    {
        let near: Vec<usize> = counts.iter().copied().filter(|&n| n <= 20).collect();
        let mut base = line(rows, h, Arm::Baseline, &near, median);
        let mut swarm = line(rows, h, Arm::Swarm, &near, median);
        base.labels.push(Label::below(0, ms(base.points[0].1)).nudge(10.0, 0.0));
        swarm.labels.push(Label::above(0, ms(swarm.points[0].1)).nudge(10.0, 0.0));
        label_end(&mut base, ms);
        label_end(&mut swarm, ms);
        label_peak(&mut swarm, true);
        let mut series = vec![base, swarm];
        let mut first = "The same runs as the first chart, zoomed in on the small swarms.".to_string();
        if have_revised {
            let mut revised = line(rows, h, Arm::SwarmRevised, &near, median);
            label_end(&mut revised, ms);
            series.push(revised);
            first = "Zoomed in on the small swarms. Where the revised swarm hides the baseline, the two are equal."
                .to_string();
        }
        let chart = frame(
            "Close-up: the first 20 clients",
            vec![first, how.clone()],
            "Median query time, milliseconds",
            &near,
            series,
        );
        save(dir, "exp_a_closeup.svg", &chart);
    }

    // 4. What the briefed eviction rule costs.
    if have(Arm::SwarmLru) {
        let mut swarm = line(rows, h, Arm::Swarm, &counts, median);
        let mut lru = line(rows, h, Arm::SwarmLru, &counts, median);
        swarm.name = "Drop well-replicated chunks first (as briefed)".to_string();
        lru.name = "Drop least recently used chunks first".to_string();
        label_peak(&mut swarm, true);
        label_peak(&mut lru, false);
        let (end, _) = end_and_peak(&swarm);
        swarm.labels.push(Label::above(end, ms(swarm.points[end].1)).nudge(12.0, 0.0));
        lru.labels.push(Label::below(end, ms(lru.points[end].1)).nudge(12.0, 0.0));
        let mut chart = frame(
            "The swarm as briefed with two rules for what to drop when a cache is full",
            vec!["Everything else is identical: same clients, same queries, same cache size.".to_string(), how.clone()],
            "Median query time, milliseconds",
            &counts,
            vec![swarm, lru],
        );
        chart.right_pad = 56.0;
        save(dir, "exp_a_eviction.svg", &chart);
    }

    // 5. The three versions of the swarm, without the baseline.
    if have_revised && have(Arm::SwarmLru) {
        let mut briefed = line(rows, h, Arm::Swarm, &counts, median);
        let mut lru = line(rows, h, Arm::SwarmLru, &counts, median);
        let mut revised = line(rows, h, Arm::SwarmRevised, &counts, median);
        briefed.name = "As briefed".to_string();
        lru.name = "+ least-recently-used eviction".to_string();
        revised.name = "+ origin while it is idle (revised)".to_string();
        label_peak(&mut briefed, true);
        let (end, _) = end_and_peak(&briefed);
        briefed.labels.push(Label::right(end, ms(briefed.points[end].1)).nudge(0.0, -7.0));
        lru.labels.push(Label::right(end, ms(lru.points[end].1)).nudge(0.0, 7.0));
        revised.labels.push(Label::right(end, ms(revised.points[end].1)).nudge(0.0, 9.0));
        revised.labels.push(Label::below(0, ms(revised.points[0].1)).nudge(10.0, 0.0));
        let alone = spread(rows, h, Arm::Baseline, counts[0], median).map(|m| m.0);
        let mut chart = frame(
            "The swarm, change by change",
            vec![
                "Three versions of the swarm on the same clients and queries. The baseline is left out.".to_string(),
                how.clone(),
            ],
            "Median query time, milliseconds",
            &counts,
            vec![briefed, lru, revised],
        );
        if let (Some(y), 1) = (alone, counts[0]) {
            chart.reference = Some(RefLine { y, text: format!("One client alone, no swarm: {}", ms(y)) });
        }
        save(dir, "exp_a_swarms.svg", &chart);
    }

    // 6. Bytes the origin had to serve.
    {
        let origin_gb: fn(&Summary) -> f64 = |s| s.origin_bytes as f64 / 1e9;
        let mut base = line(rows, h, Arm::Baseline, &counts, origin_gb);
        let mut swarm = line(rows, h, Arm::Swarm, &counts, origin_gb);
        label_end(&mut base, |v| format!("{v:.1} GB"));
        label_end(&mut swarm, |v| format!("{v:.2} GB"));
        let mut series = vec![base, swarm];
        if have_revised {
            let mut revised = line(rows, h, Arm::SwarmRevised, &counts, origin_gb);
            label_end(&mut revised, |v| format!("{v:.1} GB"));
            series.push(revised);
        }
        let mut chart = frame(
            "Data the origin had to send",
            vec![
                "Total over a whole run (200 queries per client). In a swarm, the rest came from other clients."
                    .to_string(),
                format!("Line: middle of {} simulated runs. Shading: lowest to highest run.", seeds_of(rows, h)),
            ],
            "Gigabytes sent by the origin",
            &counts,
            series,
        );
        chart.y_format = gigabytes;
        save(dir, "exp_a_origin_bytes.svg", &chart);
    }

    // 7. A different place to stand: the origin is far away and the clients
    //    sit next to each other, so another client is the better source.
    let np = "near_peers";
    let np_counts = counts_of(rows, np);
    let np_have = |arm: Arm| line(rows, np, arm, &np_counts, median).points.len() == np_counts.len();
    if np_counts.len() >= 2 && np_have(Arm::Baseline) && np_have(Arm::Swarm) && np_have(Arm::SwarmRevised) {
        let np_how = format!(
            "Line: middle of {} simulated runs. Shading: fastest to slowest run. Lower is faster.",
            seeds_of(rows, np)
        );
        // With the baseline: the pass rule (DESIGN.md, section 3), in this setting,
        // for the current design.
        let np_current = if np_have(Arm::SwarmSoonest) { Arm::SwarmSoonest } else { Arm::Swarm };
        let mut base = line(rows, np, Arm::Baseline, &np_counts, median);
        let mut swarm = line(rows, np, np_current, &np_counts, median);
        if np_current == Arm::Swarm {
            swarm.name = "Swarm, other clients first (as briefed)".to_string();
        }
        label_end(&mut base, ms);
        label_end(&mut swarm, ms);
        swarm.labels.push(Label::above(0, ms(swarm.points[0].1)).nudge(12.0, -2.0));
        let chart = frame(
            "Clients next to each other, origin far away",
            vec![
                "Origin 100 ms away. Clients 1 to 3 ms from each other on 1 Gbit/s links. Same queries as before."
                    .to_string(),
                np_how.clone(),
            ],
            "Median query time, milliseconds",
            &np_counts,
            vec![base, swarm],
        );
        save(dir, "exp_a_near_peers.svg", &chart);

        // Without the baseline: the source rules, close up.
        if let Some(chart) = rules(
            np,
            &np_counts,
            "Three rules for which source to ask: origin far away",
            "Origin 100 ms away, clients 1 to 3 ms apart on 1 Gbit/s links. The baseline is left out.",
            &np_how,
        ) {
            save(dir, "exp_a_near_peers_swarms.svg", &chart);
        } else {
            let mut briefed = line(rows, np, Arm::Swarm, &np_counts, median);
            let mut revised = line(rows, np, Arm::SwarmRevised, &np_counts, median);
            briefed.name = "Other clients first (as briefed)".to_string();
            revised.name = "Origin while it is idle (revised)".to_string();
            label_end(&mut briefed, ms);
            label_end(&mut revised, ms);
            for i in 1..briefed.points.len() - 1 {
                briefed.labels.push(Label::below(i, ms(briefed.points[i].1)));
            }
            let alone = spread(rows, np, Arm::Baseline, np_counts[0], median).map(|m| m.0);
            let mut chart = frame(
                "The same setting, swarm lines only",
                vec![
                    "Which source a client asks first decides how far the line falls. The baseline is left out."
                        .to_string(),
                    np_how,
                ],
                "Median query time, milliseconds",
                &np_counts,
                vec![briefed, revised],
            );
            if let (Some(y), 1) = (alone, np_counts[0]) {
                chart.reference = Some(RefLine { y, text: format!("One client alone, no swarm: {}", ms(y)) });
            }
            save(dir, "exp_a_near_peers_swarms.svg", &chart);
        }
    }
}
