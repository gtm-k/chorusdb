//! One client, several transfers at once.
//!
//! The owner's question: "what if a client opens 4 connections, to create a
//! swarm where it can speed itself up?" This runs one client alone against
//! an origin, with the number of transfers it may have in flight set to 1,
//! 2, 4, 6 (the default), 8, 16 and 32, with the origin near (10 ms) and far
//! (100 ms).
//!
//! What the simulator does and does not model: every node has one upload
//! rate and one download rate, shared by all its transfers. So more
//! transfers at once overlap the waiting (round trips), but they do not add
//! capacity. Real long-distance links often limit each connection
//! separately; there, several connections also add capacity. That case is
//! not measured by this experiment.
//!
//! ```text
//! cargo run --release -p chorusdb-experiments --bin exp_conn
//! ```

use chorusdb_engine::datagen::generate_sales;
use chorusdb_experiments::scenario::{query_mix, run, summarize, Arm, Params, TABLE};
use chorusdb_net::sim::NodeSpec;

const MIX_TEMPLATES: usize = 40;
const MIX_SEED: u64 = 7;
const PARALLEL: [usize; 7] = [1, 2, 4, 6, 8, 16, 32];
const SEEDS: [u64; 3] = [1, 2, 3];

fn main() {
    let dataset = generate_sales(&TABLE);
    let table_bytes = dataset.chunk_bytes();
    let mix = query_mix(TABLE.days, MIX_TEMPLATES, MIX_SEED);
    println!("setting,transfers_at_once,seed,median_ms,mean_ms,p90_ms");
    for (setting, origin_latency_ms) in [("origin_10ms", 10u64), ("origin_100ms", 100)] {
        for parallel in PARALLEL {
            for seed in SEEDS {
                let mut p = Params::experiment_a(1, Arm::SwarmSoonest, table_bytes, seed);
                p.origin = NodeSpec::mbit(100, 1000, origin_latency_ms, 1000);
                p.tuning.max_parallel = parallel;
                let r = run(&dataset, &mix, &p);
                assert!(r.errors.is_empty(), "{:?}", r.errors);
                let s = summarize(&r);
                println!("{setting},{parallel},{seed},{:.1},{:.1},{:.1}", s.median_ms, s.mean_ms, s.p90_ms);
            }
        }
    }
}
