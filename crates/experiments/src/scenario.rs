//! One simulated run: a table, a query mix, N clients, and what happened.
//!
//! Everything about a run is a pure function of [`Params`]: the same
//! parameters give the same query records, to the microsecond.

use std::sync::Arc;

use chorusdb_core::{CmpOp, Scalar};
use chorusdb_engine::datagen::{Dataset, SalesSpec, CATEGORIES, REGIONS};
use chorusdb_engine::rng::cdf;
use chorusdb_engine::{AggFn, Query, Rng};
use chorusdb_net::sim::{NodeSpec, Sim, Traffic};
use chorusdb_net::{Micros, MILLI, SECOND};
use chorusdb_node::cache::EvictionPolicy;
use chorusdb_node::client::{Announce, ClientReport, ClientStats, QueryRecord, Task, Workload};
use chorusdb_node::cluster::{build, Tuning, COORDINATOR};
use chorusdb_node::coordinator::CoordinatorStats;
use chorusdb_node::origin::{Admission, OriginStats};

/// The table used by experiment A: 2 million rows, about 100 MB.
pub const TABLE: SalesSpec = SalesSpec { rows: 2_000_000, rows_per_group: 16_384, days: 730, seed: 1 };

/// A fixed set of query templates and how often each is asked.
#[derive(Clone, Debug)]
pub struct Mix {
    /// The templates, most popular first.
    pub templates: Arc<Vec<Query>>,
    /// Cumulative popularity weights (Zipf, exponent 1).
    pub cdf: Vec<f64>,
}

/// Build the query mix: `count` templates over a table spanning `days` days.
///
/// Each template is a dashboard-style aggregate over a date window: a window
/// length (a week to half a year), a group-by (region, category, day or
/// none), a measure with one or two aggregates, and sometimes one more
/// filter. Popularity follows Zipf's law, and popular templates look at
/// recent days while rarely-asked ones reach back through history.
pub fn query_mix(days: u32, count: usize, seed: u64) -> Mix {
    let mut rng = Rng::for_stream(seed, 0x51C5);
    let windows = [7i64, 14, 30, 30, 60, 90, 90, 180];
    let mut templates = Vec::with_capacity(count);
    for rank in 0..count {
        let len = windows[rng.below(windows.len() as u64) as usize].min(days as i64);
        // How far back the window may end: the top-ranked templates stay
        // near "today", the tail may end anywhere.
        let reach = ((rank + 1) as f64 / count as f64 * 1.5).min(1.0);
        let slack = (days as i64 - len).max(0) as f64;
        let offset = (rng.f64() * reach * slack) as i64;
        let end = days as i64 - offset; // exclusive
        let start = end - len;
        let mut q =
            Query::new().filter("day", CmpOp::Ge, Scalar::I64(start)).filter("day", CmpOp::Lt, Scalar::I64(end));
        q = match rng.below(20) {
            0..=6 => q.group_by("region"),
            7..=12 => q.group_by("category"),
            13..=15 => q.group_by("day"),
            _ => q,
        };
        let measure = ["amount", "amount", "quantity", "unit_price"][rng.below(4) as usize];
        q = match rng.below(4) {
            0 => q.agg(AggFn::Sum, measure).count(),
            1 => q.agg(AggFn::Avg, measure),
            2 => q.agg(AggFn::Min, measure).agg(AggFn::Max, measure),
            _ => q.agg(AggFn::Sum, measure),
        };
        q = match rng.below(20) {
            0..=2 => q.filter(
                "region",
                CmpOp::Eq,
                Scalar::Str(REGIONS[rng.below(REGIONS.len() as u64) as usize].to_string()),
            ),
            3..=4 => q.filter(
                "category",
                CmpOp::Eq,
                Scalar::Str(CATEGORIES[rng.below(CATEGORIES.len() as u64) as usize].to_string()),
            ),
            5..=6 => q.filter("quantity", CmpOp::Ge, Scalar::I64(2 + rng.below(5) as i64)),
            _ => q,
        };
        templates.push(q);
    }
    let weights: Vec<f64> = (0..count).map(|r| 1.0 / (r + 1) as f64).collect();
    Mix { templates: Arc::new(templates), cdf: cdf(&weights) }
}

/// Everything that defines one run.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Params {
    /// Number of clients.
    pub clients: usize,
    /// Client behaviour (swarm or baseline, cache budget, eviction...).
    pub tuning: Tuning,
    /// The origin's link.
    pub origin: NodeSpec,
    /// The origin tells clients that can go elsewhere "busy" while what it
    /// still has to send would take longer than this.
    pub origin_busy_after: Micros,
    /// The coordinator's link.
    pub coordinator: NodeSpec,
    /// Client upload rate in Mbit/s.
    pub client_up_mbit: u64,
    /// Client download rate in Mbit/s.
    pub client_down_mbit: u64,
    /// Client access latency range in milliseconds (uniform, inclusive).
    pub client_latency_ms: (u64, u64),
    /// Client CPU speed range in thousandths of the reference (uniform).
    pub client_cpu_milli: (u32, u32),
    /// Queries each client runs.
    pub queries_per_client: usize,
    /// Mean think time between a client's queries (exponential).
    pub think_mean: Micros,
    /// Clients join at a uniformly random time in `[0, ramp)`.
    pub ramp: Micros,
    /// Seed for links, join times, think times and query choices.
    pub seed: u64,
}

/// The longest a client of the batched arm leaves a stored or evicted chunk
/// unreported to the directory.
pub const REPORT_WITHIN: Micros = 100 * MILLI;

/// Which system a run measures.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Arm {
    /// Same clients, peer sharing off: every chunk comes from the origin.
    Baseline,
    /// The swarm as briefed (peers first, replication-aware eviction).
    Swarm,
    /// The swarm with plain least-recently-used eviction (challenge C2).
    SwarmLru,
    /// The revised swarm: origin while it is idle, then peers; LRU eviction.
    SwarmRevised,
    /// One source rule: every request goes to the source expected to answer
    /// it soonest; LRU eviction.
    SwarmSoonest,
    /// As `SwarmSoonest`, but a client reports what it stored and evicted
    /// to the directory in batches (when a question ends, and at least
    /// every [`REPORT_WITHIN`] while one runs), not once per chunk.
    SwarmSoonestBatched,
}

impl Arm {
    /// Every arm, in reporting order.
    pub const ALL: [Arm; 6] =
        [Arm::Baseline, Arm::Swarm, Arm::SwarmLru, Arm::SwarmRevised, Arm::SwarmSoonest, Arm::SwarmSoonestBatched];

    /// Short stable name used in result files.
    pub fn key(self) -> &'static str {
        match self {
            Arm::Baseline => "baseline",
            Arm::Swarm => "swarm",
            Arm::SwarmLru => "swarm_lru",
            Arm::SwarmRevised => "swarm_revised",
            Arm::SwarmSoonest => "swarm_soonest",
            Arm::SwarmSoonestBatched => "swarm_soonest_batched",
        }
    }

    /// The inverse of [`Arm::key`].
    pub fn from_key(key: &str) -> Option<Arm> {
        Arm::ALL.into_iter().find(|a| a.key() == key)
    }
}

impl Params {
    /// The headline setting of experiment A for `clients` clients.
    ///
    /// Two choices make the question answerable at all (see
    /// `docs/RESULTS.md`): the cache holds a tenth of the table, so the
    /// typical query has to fetch something, and the origin uploads at
    /// 100 Mbit/s, so it runs out of capacity inside the tested range.
    pub fn experiment_a(clients: usize, arm: Arm, table_bytes: u64, seed: u64) -> Params {
        let budget = table_bytes / 10;
        let tuning = match arm {
            Arm::Baseline => Tuning::baseline(budget),
            Arm::Swarm => Tuning::swarm(budget),
            Arm::SwarmLru => Tuning { eviction: EvictionPolicy::Lru, ..Tuning::swarm(budget) },
            Arm::SwarmRevised => Tuning::revised(budget),
            Arm::SwarmSoonest => Tuning::soonest(budget),
            Arm::SwarmSoonestBatched => {
                Tuning { announce: Announce::Batched { within: REPORT_WITHIN }, ..Tuning::soonest(budget) }
            }
        };
        Params {
            clients,
            tuning,
            origin: NodeSpec::mbit(100, 1000, 10, 1000),
            origin_busy_after: 60 * MILLI,
            coordinator: NodeSpec::mbit(100, 100, 10, 1000),
            client_up_mbit: 20,
            client_down_mbit: 100,
            client_latency_ms: (5, 25),
            client_cpu_milli: (500, 2000),
            queries_per_client: 200,
            think_mean: SECOND,
            ramp: 30 * SECOND,
            seed,
        }
    }
}

/// What came out of one run.
#[derive(Clone, Debug)]
pub struct RunResult {
    /// Every query of every client.
    pub queries: Vec<QueryRecord>,
    /// Per-client counters.
    pub clients: Vec<ClientStats>,
    /// The origin's counters.
    pub origin: OriginStats,
    /// The coordinator's counters.
    pub coordinator: CoordinatorStats,
    /// The coordinator's network traffic.
    pub coordinator_traffic: Traffic,
    /// Virtual time at which the last event happened.
    pub end: Micros,
    /// Simulator events processed.
    pub events: u64,
    /// Failures reported by clients (expected to be empty).
    pub errors: Vec<String>,
}

/// The link and CPU of client `i` in a run with seed `seed`.
pub fn client_spec(p: &Params, i: usize) -> NodeSpec {
    let mut rng = Rng::for_stream(p.seed, 1_000_000 + i as u64);
    let (lo, hi) = p.client_latency_ms;
    let latency = lo + rng.below(hi - lo + 1);
    let (clo, chi) = p.client_cpu_milli;
    let cpu = clo + rng.below((chi - clo + 1) as u64) as u32;
    NodeSpec::mbit(p.client_up_mbit, p.client_down_mbit, latency, cpu)
}

/// The workload of client `i`: when it joins and which queries it asks when.
/// It depends only on the seed and `i`, so the swarm and the baseline run the
/// very same queries at the very same think times.
pub fn client_workload(p: &Params, mix: &Mix, i: usize) -> Workload {
    let mut rng = Rng::for_stream(p.seed, 2_000_000 + i as u64);
    let start_at = if p.ramp == 0 { 0 } else { rng.below(p.ramp) };
    let steps = (0..p.queries_per_client)
        .map(|_| {
            let think = (rng.exp(p.think_mean as f64) as Micros).max(MILLI);
            (think, Task::Query { template: rng.pick(&mix.cdf) })
        })
        .collect();
    Workload { start_at, templates: mix.templates.clone(), steps, writes: Vec::new() }
}

/// Run one scenario on the simulator.
pub fn run(dataset: &Dataset, mix: &Mix, p: &Params) -> RunResult {
    let workloads = (0..p.clients).map(|i| client_workload(p, mix, i)).collect();
    run_workloads(dataset, p, workloads, None).result
}

/// A run with everything each client reported.
#[derive(Clone, Debug)]
pub struct Detailed {
    /// The summary every run gives.
    pub result: RunResult,
    /// Each client's full report: its queries, writes and the heads it adopted.
    pub reports: Vec<ClientReport>,
    /// Each client's counters at the moment asked for (empty if none was).
    pub counters_then: Vec<ClientStats>,
}

/// Run one scenario with the given workload per client (one per client, in
/// client order). With `look_at`, the clients' counters are also read at
/// that virtual time; reading them does not change the run.
pub fn run_workloads(dataset: &Dataset, p: &Params, workloads: Vec<Workload>, look_at: Option<Micros>) -> Detailed {
    assert_eq!(workloads.len(), p.clients, "one workload per client");
    let admission = Admission { uplink: p.origin.up, busy_after: p.origin_busy_after };
    let (nodes, handles) = build(dataset, p.seed, p.tuning, admission, workloads);
    let mut sim = Sim::new();
    let mut specs = vec![p.origin, p.coordinator];
    specs.extend((0..p.clients).map(|i| client_spec(p, i)));
    for (spec, node) in specs.into_iter().zip(nodes) {
        sim.add_node(spec, node);
    }
    let mut counters_then = Vec::new();
    if let Some(t) = look_at {
        sim.run_until(t);
        counters_then = handles.clients.iter().map(|c| c.lock().unwrap().stats).collect();
    }
    let end = sim.run();

    let mut queries = Vec::new();
    let mut clients = Vec::new();
    let mut errors = Vec::new();
    let mut reports = Vec::with_capacity(handles.clients.len());
    for c in &handles.clients {
        let r = c.lock().unwrap();
        queries.extend(r.queries.iter().cloned());
        clients.push(r.stats);
        errors.extend(r.errors.iter().cloned());
        if !r.done {
            errors.push("a client did not finish its workload".to_string());
        }
        reports.push(r.clone());
    }
    let origin = *handles.origin.lock().unwrap();
    let coordinator = handles.coordinator.lock().unwrap().clone();
    let result = RunResult {
        queries,
        clients,
        origin,
        coordinator,
        coordinator_traffic: sim.stats().traffic[COORDINATOR as usize],
        end,
        events: sim.stats().events,
        errors,
    };
    Detailed { result, reports, counters_then }
}

/// The value at quantile `q` (0..=1) of `sorted` (ascending), by the
/// nearest-rank method. Returns 0 for an empty slice.
pub fn quantile(sorted: &[u64], q: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = (q * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

/// The headline numbers of one run.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Summary {
    /// Queries measured.
    pub queries: usize,
    /// Median query time in milliseconds.
    pub median_ms: f64,
    /// Mean query time in milliseconds.
    pub mean_ms: f64,
    /// 90th percentile query time in milliseconds.
    pub p90_ms: f64,
    /// 99th percentile query time in milliseconds.
    pub p99_ms: f64,
    /// Share of queries answered without fetching any chunk.
    pub local_share: f64,
    /// Chunk and manifest bytes clients received from the origin.
    pub origin_bytes: u64,
    /// Chunk and manifest bytes clients received from peers.
    pub peer_bytes: u64,
    /// Bytes of chunks the queries needed (cached or not).
    pub needed_bytes: u64,
    /// Virtual seconds from start to the last event.
    pub duration_s: f64,
    /// Messages the coordinator received.
    pub coordinator_msgs: u64,
    /// Bytes of chunk data evicted from client caches.
    pub evicted_bytes: u64,
}

/// Summarise a run.
pub fn summarize(r: &RunResult) -> Summary {
    let mut lat: Vec<u64> = r.queries.iter().map(|q| q.end - q.start).collect();
    lat.sort_unstable();
    let ms = |us: u64| us as f64 / 1000.0;
    let n = lat.len().max(1);
    Summary {
        queries: lat.len(),
        median_ms: ms(quantile(&lat, 0.5)),
        mean_ms: lat.iter().sum::<u64>() as f64 / n as f64 / 1000.0,
        p90_ms: ms(quantile(&lat, 0.9)),
        p99_ms: ms(quantile(&lat, 0.99)),
        local_share: r.queries.iter().filter(|q| q.chunks_fetched == 0).count() as f64 / n as f64,
        origin_bytes: r.clients.iter().map(|c| c.bytes_from_origin).sum(),
        peer_bytes: r.clients.iter().map(|c| c.bytes_from_peers).sum(),
        needed_bytes: r.queries.iter().map(|q| q.bytes_needed).sum(),
        duration_s: r.end as f64 / 1e6,
        coordinator_msgs: r.coordinator.received.values().sum(),
        evicted_bytes: r.clients.iter().map(|c| c.evicted_bytes).sum(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chorusdb_engine::datagen::generate_sales;
    use chorusdb_engine::plan;

    #[test]
    fn quantiles_by_nearest_rank() {
        let v = [10, 20, 30, 40];
        assert_eq!(quantile(&v, 0.5), 20);
        assert_eq!(quantile(&v, 0.75), 30);
        assert_eq!(quantile(&v, 1.0), 40);
        assert_eq!(quantile(&v, 0.0), 10);
        assert_eq!(quantile(&[], 0.5), 0);
        assert_eq!(quantile(&[7], 0.99), 7);
    }

    #[test]
    fn the_mix_is_fixed_valid_and_skewed() {
        let ds = generate_sales(&SalesSpec { rows: 20_000, rows_per_group: 500, days: 730, seed: 1 });
        let a = query_mix(730, 40, 7);
        let b = query_mix(730, 40, 7);
        assert_eq!(a.templates, b.templates);
        assert_eq!(a.templates.len(), 40);
        for q in a.templates.iter() {
            let p = plan(&ds.manifest, q).unwrap();
            assert!(!p.groups.is_empty());
            assert!(p.groups_skipped() > 0, "every template is a date window");
        }
        // Zipf: the top template is asked about a quarter of the time.
        let top = a.cdf[0] / a.cdf[39];
        assert!((0.2..0.3).contains(&top), "{top}");
    }

    #[test]
    fn both_arms_get_the_same_workload() {
        let mix = query_mix(730, 40, 7);
        let swarm = Params::experiment_a(5, Arm::Swarm, 1_000_000, 3);
        let base = Params::experiment_a(5, Arm::Baseline, 1_000_000, 3);
        for i in 0..5 {
            let (a, b) = (client_workload(&swarm, &mix, i), client_workload(&base, &mix, i));
            assert_eq!(a.start_at, b.start_at);
            assert_eq!(a.steps, b.steps);
            assert_eq!(client_spec(&swarm, i), client_spec(&base, i));
        }
        assert_ne!(client_workload(&swarm, &mix, 0).steps, client_workload(&swarm, &mix, 1).steps);
    }

    #[test]
    fn a_small_run_completes_and_is_reproducible() {
        let ds = generate_sales(&SalesSpec { rows: 60_000, rows_per_group: 2_000, days: 730, seed: 1 });
        let mix = query_mix(730, 20, 7);
        let mut p = Params::experiment_a(4, Arm::Swarm, ds.chunk_bytes(), 11);
        p.queries_per_client = 25;
        let a = run(&ds, &mix, &p);
        let b = run(&ds, &mix, &p);
        assert!(a.errors.is_empty(), "{:?}", a.errors);
        assert_eq!(a.queries, b.queries);
        assert_eq!(a.end, b.end);
        // Pausing to read the counters does not change the run.
        let workloads = (0..p.clients).map(|i| client_workload(&p, &mix, i)).collect();
        let c = run_workloads(&ds, &p, workloads, Some(3 * SECOND));
        assert_eq!(c.result.queries, a.queries);
        assert_eq!(c.result.end, a.end);
        assert_eq!(c.counters_then.len(), 4);
        assert_eq!(c.reports.len(), 4);
        let s = summarize(&a);
        assert_eq!(s.queries, 100);
        assert!(s.median_ms > 0.0 && s.p99_ms >= s.p90_ms && s.p90_ms >= s.median_ms);
        assert!(s.peer_bytes > 0);
    }
}
