//! Experiment B, "10 becomes 11": one client changes one value mid-run.
//!
//! ```text
//! exp_b [run|charts|all] [--ns 2,5,10] [--seeds N] [--arms a,b] [--threads N]
//!       [--one-seed-above N] [--out results/exp_b] [--charts docs/charts]
//! ```
//!
//! Same table, query mix, clients and seeds as the headline setting of
//! experiment A. One minute in, client 0 raises one `quantity` from 10 to
//! 11. Measured: how long until every other client knows, how long until
//! each has an answer that reads the changed data, how many bytes moved,
//! and whether any answer mixed the two versions (checked against answers
//! computed here, straight from each version of the table).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use chorusdb_core::{chunk, ChunkEntry, Column, Hash, Manifest, Scalar, VerifiedBlob};
use chorusdb_engine::datagen::{generate_sales, Dataset};
use chorusdb_engine::{execute, plan};
use chorusdb_experiments::chart::{Label, LineChart, Series, ORANGE, VIOLET};
use chorusdb_experiments::scenario::{client_workload, quantile, query_mix, run_workloads, Arm, Mix, Params, TABLE};
use chorusdb_net::{Micros, SECOND};
use chorusdb_node::client::{Update, Via};

const CLIENT_COUNTS: [usize; 7] = [2, 5, 10, 20, 50, 100, 200];
const ARMS: [Arm; 3] = [Arm::Baseline, Arm::Swarm, Arm::SwarmSoonest];
const MIX_TEMPLATES: usize = 40;
const MIX_SEED: u64 = 7;
/// When the writer asks for the change.
const WRITE_AT: Micros = 60 * SECOND;
/// The client that makes the change.
const WRITER: usize = 0;

/// The one value that changes, and what follows from it.
struct Change {
    row: u64,
    group: usize,
    old: i64,
    new: i64,
    /// Size of the rewritten chunk.
    chunk_bytes: u64,
    /// Size of the manifest before and after.
    manifest_before: u64,
    manifest_after: u64,
    /// Templates whose plan reads the changed chunk.
    reads: BTreeSet<u32>,
    /// Share of questions asked that read the changed chunk.
    reads_share: f64,
    /// Share of questions asked whose answer is different afterwards.
    differs_share: f64,
    /// The right answer to every template, before and after.
    want_before: Vec<Hash>,
    want_after: Vec<Hash>,
}

fn popularity(mix: &Mix, template: usize) -> f64 {
    let lo = if template == 0 { 0.0 } else { mix.cdf[template - 1] };
    (mix.cdf[template] - lo) / mix.cdf[mix.cdf.len() - 1]
}

/// Pick the value to change and work out, independently of any client,
/// what the table and every answer look like afterwards.
fn choose_change(ds: &Dataset, mix: &Mix) -> Change {
    let m = &ds.manifest;
    let qcol = m.column_index("quantity").expect("quantity column");
    let n_cols = m.columns().len();
    let plans: Vec<_> = mix.templates.iter().map(|q| plan(m, q).expect("valid template")).collect();

    // The `quantity` chunk that the largest share of questions reads.
    let mut weight = vec![0.0f64; m.groups().len()];
    for (t, p) in plans.iter().enumerate() {
        if p.columns.contains(&qcol) {
            for &g in &p.groups {
                weight[g] += popularity(mix, t);
            }
        }
    }
    let group = (0..weight.len()).fold(0, |best, g| if weight[g] > weight[best] { g } else { best });

    // Rows in it whose quantity is 10. Of a spread of them, take the one
    // whose change alters the answers to the largest share of questions, so
    // that an answer mixing the two versions could not pass for a right one.
    let blob = &ds.chunks[group * n_cols + qcol];
    let Column::I64(values) = chunk::decode(blob).expect("generated chunk") else { panic!("quantity is i64") };
    let tens: Vec<usize> = (0..values.len()).filter(|&i| values[i] == 10).collect();
    assert!(!tens.is_empty(), "no quantity of 10 in the chosen row group");
    let before: u64 = m.groups()[..group].iter().map(|g| g.rows as u64).sum();
    let mut store: BTreeMap<Hash, VerifiedBlob> = ds.chunks.iter().map(|b| (b.name(), b.clone())).collect();
    let answers = |manifest: &Manifest, store: &BTreeMap<Hash, VerifiedBlob>| -> Vec<Hash> {
        mix.templates
            .iter()
            .map(|q| execute(manifest, &plan(manifest, q).unwrap(), store).expect("reference answer").digest())
            .collect()
    };
    let want_before = answers(m, &store);
    let reads: BTreeSet<u32> = plans
        .iter()
        .enumerate()
        .filter(|(_, p)| p.columns.contains(&qcol) && p.groups.contains(&group))
        .map(|(t, _)| t as u32)
        .collect();
    let reads_share: f64 = reads.iter().map(|&t| popularity(mix, t as usize)).sum();

    let tries = 12.min(tens.len());
    let mut best: Option<Change> = None;
    for k in 0..tries {
        let off = tens[k * tens.len() / tries];
        let mut changed = values.clone();
        let (old, new) = (changed[off], changed[off] + 1);
        changed[off] = new;
        let col = Column::I64(changed);
        let new_blob = VerifiedBlob::seal(Arc::from(chunk::encode(&col).expect("valid column")));
        let st = chunk::stats(&col).expect("valid column");
        let entry = ChunkEntry { name: new_blob.name(), bytes: new_blob.len() as u32, min: st.min, max: st.max };
        let after: Manifest = m.with_replaced_chunk(group, qcol, entry).expect("valid replacement");
        store.insert(new_blob.name(), new_blob.clone());
        let want_after = answers(&after, &store);
        store.remove(&new_blob.name());
        let differs_share: f64 =
            (0..plans.len()).filter(|&t| want_before[t] != want_after[t]).map(|t| popularity(mix, t)).sum();
        if best.as_ref().is_none_or(|b| differs_share > b.differs_share) {
            best = Some(Change {
                row: before + off as u64,
                group,
                old,
                new,
                chunk_bytes: new_blob.len() as u64,
                manifest_before: ds.manifest_blob.len() as u64,
                manifest_after: after.encode().len() as u64,
                reads: reads.clone(),
                reads_share,
                differs_share,
                want_before: want_before.clone(),
                want_after,
            });
        }
    }
    best.expect("at least one candidate")
}

/// What one run produced. Times are milliseconds after the writer began
/// the change (it first finishes the question it is on).
#[derive(Clone, Debug)]
struct Row {
    arm: Arm,
    clients: usize,
    seed: u64,
    /// From the writer asking to the writer holding the signed new head.
    write_ms: f64,
    /// Other clients: when each first knew of the new head.
    know_median_ms: f64,
    know_max_ms: f64,
    /// Other clients that first heard from another client / from their own check.
    by_gossip: usize,
    by_pull: usize,
    /// Other clients: when each first had an answer computed on the new version.
    answer_median_ms: f64,
    answer_max_ms: f64,
    /// Other clients: when each first had an answer that read the changed chunk.
    read_median_ms: f64,
    read_max_ms: f64,
    /// How many other clients asked such a question before the run ended.
    readers: usize,
    /// Queries answered on the old and on the new version.
    queries_old: usize,
    queries_new: usize,
    /// Old-version answers that came back after the change was accepted
    /// (questions already under way: allowed).
    old_in_flight: usize,
    /// Old-version answers to questions asked after the change was accepted
    /// (must be zero).
    old_asked_after: usize,
    /// Answers that match neither version's right answer (must be zero).
    wrong: usize,
    /// Manifest bytes fetched by all clients after the writer asked, and how
    /// much of that came from other clients.
    manifest_bytes: u64,
    manifest_from_peers: u64,
    /// Bytes of the new chunk fetched: its size times the readers.
    chunk_bytes: u64,
    /// Median time of each other client's first question after the change,
    /// and of all questions in the run.
    first_after_ms: f64,
    usual_ms: f64,
}

const HEADER: &str = "arm,clients,seed,write_ms,know_median_ms,know_max_ms,by_gossip,by_pull,answer_median_ms,answer_max_ms,read_median_ms,read_max_ms,readers,queries_old,queries_new,old_in_flight,old_asked_after,wrong,manifest_bytes,manifest_from_peers,chunk_bytes,first_after_ms,usual_ms";

fn row_line(r: &Row) -> String {
    format!(
        "{},{},{},{:.3},{:.3},{:.3},{},{},{:.3},{:.3},{:.3},{:.3},{},{},{},{},{},{},{},{},{},{:.3},{:.3}",
        r.arm.key(),
        r.clients,
        r.seed,
        r.write_ms,
        r.know_median_ms,
        r.know_max_ms,
        r.by_gossip,
        r.by_pull,
        r.answer_median_ms,
        r.answer_max_ms,
        r.read_median_ms,
        r.read_max_ms,
        r.readers,
        r.queries_old,
        r.queries_new,
        r.old_in_flight,
        r.old_asked_after,
        r.wrong,
        r.manifest_bytes,
        r.manifest_from_peers,
        r.chunk_bytes,
        r.first_after_ms,
        r.usual_ms
    )
}

fn parse_row(line: &str) -> Option<Row> {
    let f: Vec<&str> = line.split(',').collect();
    if f.len() != 23 {
        return None;
    }
    Some(Row {
        arm: Arm::from_key(f[0])?,
        clients: f[1].parse().ok()?,
        seed: f[2].parse().ok()?,
        write_ms: f[3].parse().ok()?,
        know_median_ms: f[4].parse().ok()?,
        know_max_ms: f[5].parse().ok()?,
        by_gossip: f[6].parse().ok()?,
        by_pull: f[7].parse().ok()?,
        answer_median_ms: f[8].parse().ok()?,
        answer_max_ms: f[9].parse().ok()?,
        read_median_ms: f[10].parse().ok()?,
        read_max_ms: f[11].parse().ok()?,
        readers: f[12].parse().ok()?,
        queries_old: f[13].parse().ok()?,
        queries_new: f[14].parse().ok()?,
        old_in_flight: f[15].parse().ok()?,
        old_asked_after: f[16].parse().ok()?,
        wrong: f[17].parse().ok()?,
        manifest_bytes: f[18].parse().ok()?,
        manifest_from_peers: f[19].parse().ok()?,
        chunk_bytes: f[20].parse().ok()?,
        first_after_ms: f[21].parse().ok()?,
        usual_ms: f[22].parse().ok()?,
    })
}

struct Args {
    mode: String,
    seeds: u64,
    one_seed_above: usize,
    counts: Vec<usize>,
    threads: usize,
    arms: Vec<Arm>,
    out: PathBuf,
    charts: PathBuf,
}

fn parse_args() -> Args {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let mut a = Args {
        mode: "all".to_string(),
        seeds: 5,
        one_seed_above: 100,
        counts: CLIENT_COUNTS.to_vec(),
        threads: std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1),
        arms: ARMS.to_vec(),
        out: PathBuf::from("results/exp_b"),
        charts: PathBuf::from("docs/charts"),
    };
    let mut i = 0;
    while i < argv.len() {
        let value = |i: usize| argv.get(i + 1).unwrap_or_else(|| panic!("{} needs a value", argv[i])).clone();
        match argv[i].as_str() {
            "run" | "charts" | "all" => a.mode = argv[i].clone(),
            "--seeds" => {
                a.seeds = value(i).parse().expect("--seeds N");
                i += 1;
            }
            "--one-seed-above" => {
                a.one_seed_above = value(i).parse().expect("--one-seed-above N");
                i += 1;
            }
            "--ns" => {
                a.counts = value(i).split(',').map(|x| x.parse().expect("--ns 2,5,10")).collect();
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

fn millis(us: Micros) -> f64 {
    us as f64 / 1000.0
}

/// Median and largest of `v` in milliseconds (0 if empty).
fn median_max(mut v: Vec<Micros>) -> (f64, f64) {
    v.sort_unstable();
    (millis(quantile(&v, 0.5)), millis(v.last().copied().unwrap_or(0)))
}

fn one_run(ds: &Dataset, mix: &Mix, change: &Change, arm: Arm, clients: usize, seed: u64) -> Row {
    let p = Params::experiment_a(clients, arm, ds.chunk_bytes(), seed);
    let mut workloads: Vec<_> = (0..clients).map(|i| client_workload(&p, mix, i)).collect();
    workloads[WRITER]
        .writes
        .push((WRITE_AT, Update { row: change.row, column: "quantity".to_string(), value: Scalar::I64(change.new) }));
    let d = run_workloads(ds, &p, workloads, Some(WRITE_AT));
    let what = format!("{} n={clients} seed={seed}", arm.key());
    assert!(d.result.errors.is_empty(), "{what}: {:?}", &d.result.errors[..d.result.errors.len().min(3)]);

    let w = &d.reports[WRITER].writes;
    assert!(w.len() == 1 && w[0].ok && w[0].version == 2, "{what}: the write failed: {w:?}");
    // The writer finishes the question it is on before it starts the write.
    let asked = w[0].start;
    assert!(asked >= WRITE_AT, "{what}");
    assert_eq!(w[0].chunk_bytes, change.chunk_bytes, "{what}: the writer built a different chunk");
    assert_eq!(w[0].manifest_bytes, change.manifest_after, "{what}: the writer built a different manifest");
    let accepted = w[0].end;

    let (mut know, mut answer, mut read, mut first_after) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut by_gossip, mut by_pull) = (0, 0);
    let (mut queries_old, mut queries_new, mut old_in_flight, mut old_asked_after, mut wrong) = (0, 0, 0, 0, 0);
    let mut all = Vec::new();
    for (i, r) in d.reports.iter().enumerate() {
        let mut last_version = 0;
        for q in &r.queries {
            assert!(q.ok, "{what}: a query failed");
            assert!(q.version == 1 || q.version == 2, "{what}: version {}", q.version);
            assert!(q.version >= last_version, "{what}: client {i} went back a version");
            last_version = q.version;
            let want = if q.version == 1 { &change.want_before } else { &change.want_after };
            if q.digest != want[q.template as usize] {
                wrong += 1;
            }
            if q.version == 1 {
                queries_old += 1;
                if q.end > accepted {
                    old_in_flight += 1;
                }
                if q.start >= accepted {
                    old_asked_after += 1;
                }
            } else {
                queries_new += 1;
            }
            all.push(q.end - q.start);
        }
        if i == WRITER {
            continue;
        }
        let knew = r.heads.iter().find(|e| e.version >= 2).unwrap_or_else(|| panic!("{what}: client {i} never knew"));
        know.push(knew.at.saturating_sub(asked));
        match knew.via {
            Via::Gossip => by_gossip += 1,
            Via::Pull => by_pull += 1,
            other => panic!("{what}: client {i} learned of the change by {other:?}"),
        }
        let first_new = r.queries.iter().find(|q| q.version >= 2);
        answer.push(first_new.unwrap_or_else(|| panic!("{what}: client {i} never used it")).end - asked);
        if let Some(q) = r.queries.iter().find(|q| q.version >= 2 && change.reads.contains(&q.template)) {
            read.push(q.end - asked);
        }
        if let Some(q) = r.queries.iter().find(|q| q.start >= accepted) {
            first_after.push(q.end - q.start);
        }
    }
    all.sort_unstable();
    first_after.sort_unstable();
    let readers = read.len();
    let (know_median_ms, know_max_ms) = median_max(know);
    let (answer_median_ms, answer_max_ms) = median_max(answer);
    let (read_median_ms, read_max_ms) = median_max(read);
    let then = &d.counters_then;
    let now = &d.result.clients;
    Row {
        arm,
        clients,
        seed,
        write_ms: millis(accepted - asked),
        know_median_ms,
        know_max_ms,
        by_gossip,
        by_pull,
        answer_median_ms,
        answer_max_ms,
        read_median_ms,
        read_max_ms,
        readers,
        queries_old,
        queries_new,
        old_in_flight,
        old_asked_after,
        wrong,
        manifest_bytes: now.iter().zip(then).map(|(a, b)| a.manifest_bytes - b.manifest_bytes).sum(),
        manifest_from_peers: now
            .iter()
            .zip(then)
            .map(|(a, b)| a.manifest_bytes_from_peers - b.manifest_bytes_from_peers)
            .sum(),
        chunk_bytes: change.chunk_bytes * readers as u64,
        first_after_ms: millis(quantile(&first_after, 0.5)),
        usual_ms: millis(quantile(&all, 0.5)),
    }
}

fn simulate(args: &Args) {
    let started = Instant::now();
    let ds = generate_sales(&TABLE);
    let mix = query_mix(TABLE.days, MIX_TEMPLATES, MIX_SEED);
    let change = choose_change(&ds, &mix);
    let note = format!(
        "row {} (row group {}): quantity {} becomes {}; new chunk {} bytes; manifest {} bytes before, {} after; {:.1}% of questions read the changed chunk, {:.1}% get a different answer",
        change.row,
        change.group,
        change.old,
        change.new,
        change.chunk_bytes,
        change.manifest_before,
        change.manifest_after,
        change.reads_share * 100.0,
        change.differs_share * 100.0
    );
    eprintln!("{note}");

    struct Job {
        arm: Arm,
        clients: usize,
        seed: u64,
    }
    let mut jobs = Vec::new();
    for &arm in &args.arms {
        for &clients in &args.counts {
            let seeds = if clients > args.one_seed_above { 1 } else { args.seeds };
            for seed in 1..=seeds {
                jobs.push(Job { arm, clients, seed });
            }
        }
    }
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
                let row = one_run(&ds, &mix, &change, job.arm, job.clients, job.seed);
                results.lock().unwrap().push(row);
                let k = done.fetch_add(1, Ordering::Relaxed) + 1;
                if k.is_multiple_of(10) || k == jobs.len() {
                    eprintln!("  {k}/{} runs, {:.0}s", jobs.len(), started.elapsed().as_secs_f64());
                }
            });
        }
    });

    // Merge with what is on disk: a point run now replaces the stored one.
    let mut merged: BTreeMap<(Arm, usize, u64), Row> = BTreeMap::new();
    for row in load(&args.out).into_iter().chain(results.into_inner().unwrap()) {
        merged.insert((row.arm, row.clients, row.seed), row);
    }
    let mut text = format!("# {note}\n{HEADER}\n");
    for row in merged.values() {
        text.push_str(&row_line(row));
        text.push('\n');
    }
    fs::create_dir_all(&args.out).expect("create output directory");
    fs::write(args.out.join("runs.csv"), text).expect("write runs");
    eprintln!("simulated in {:.0}s", started.elapsed().as_secs_f64());
}

fn load(out: &Path) -> Vec<Row> {
    let Ok(text) = fs::read_to_string(out.join("runs.csv")) else { return Vec::new() };
    text.lines().filter_map(parse_row).collect()
}

/// The middle, lowest and highest value of `f` over the seeds of one point.
fn spread(rows: &[Row], arm: Arm, clients: usize, f: fn(&Row) -> f64) -> Option<(f64, f64, f64)> {
    let mut v: Vec<f64> = rows.iter().filter(|r| r.arm == arm && r.clients == clients).map(f).collect();
    if v.is_empty() {
        return None;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    Some((v[(v.len() - 1) / 2], v[0], v[v.len() - 1]))
}

fn line(rows: &[Row], arm: Arm, counts: &[usize], f: fn(&Row) -> f64) -> Series {
    let (name, color) = match arm {
        Arm::Baseline => ("Origin only (baseline)", ORANGE),
        _ => ("Swarm", VIOLET),
    };
    let mut points = Vec::new();
    let mut band = Vec::new();
    for &n in counts {
        if let Some((mid, lo, hi)) = spread(rows, arm, n, f) {
            points.push((n as f64, mid));
            band.push((lo, hi));
        }
    }
    Series { name: name.to_string(), color, points, band, labels: Vec::new() }
}

/// Seconds, for an axis tick or a label: whole above ten, else one decimal.
fn secs(v: f64) -> String {
    if v >= 10.0 || v == 0.0 {
        format!("{v:.0}")
    } else {
        format!("{v:.1}")
    }
}

/// The two lines of the chart. The swarm as briefed is in the results file
/// and the write-up's table, not here: its colour and the soonest-source
/// rule's cannot be told apart by every reader (see `chart::VIOLET`).
const DRAWN: [Arm; 2] = [Arm::Baseline, Arm::SwarmSoonest];

/// Draw the charts for whatever results are present.
fn draw(dir: &Path, rows: &[Row]) {
    let mut counts: Vec<usize> = rows.iter().map(|r| r.clients).collect();
    counts.sort_unstable();
    counts.dedup();
    if counts.len() < 2 {
        eprintln!("no results; nothing to draw");
        return;
    }
    let seeds = |n: usize| rows.iter().filter(|r| r.arm == Arm::SwarmSoonest && r.clients == n).count();
    let most = counts.iter().map(|&n| seeds(n)).max().unwrap_or(0);
    let single: Vec<String> = counts.iter().filter(|&&n| seeds(n) == 1).map(|n| n.to_string()).collect();
    let mut how = format!("Line: middle of {most} simulated runs");
    if !single.is_empty() {
        how.push_str(&format!(" (1 run at {} clients)", single.join(" and ")));
    }
    how.push_str(". Shading: lowest to highest run.");

    // How long until the last client knows, in seconds.
    let know: fn(&Row) -> f64 = |r| r.know_max_ms / 1000.0;
    let mut series: Vec<Series> = DRAWN.iter().map(|&arm| line(rows, arm, &counts, know)).collect();
    series.retain(|s| s.points.len() >= 2);
    if series.len() == DRAWN.len() {
        for s in series.iter_mut() {
            let end = s.points.len() - 1;
            s.labels.push(Label::right(end, format!("{} s", secs(s.points[end].1))));
        }
        let chart = LineChart {
            title: "One value changes: how long until the last client knows".to_string(),
            subtitle: vec![
                "Time from one client asking for the change until every other client holds the new signed head."
                    .to_string(),
                "Origin only: a client finds out when it next asks a question. Swarm: clients also tell each other."
                    .to_string(),
                how.clone(),
            ],
            x_title: "Number of clients".to_string(),
            y_title: "Seconds until the last client knows".to_string(),
            x_ticks: counts.iter().map(|&n| n as f64).collect(),
            x_log: true,
            y_max: None,
            y_format: secs,
            series,
            reference: None,
            right_pad: 64.0,
            width: 760.0,
            height: 460.0,
        };
        fs::create_dir_all(dir).expect("create chart directory");
        let path = dir.join("exp_b_spread.svg");
        fs::write(&path, chart.to_svg()).expect("write chart");
        eprintln!("wrote {}", path.display());
    }
}
