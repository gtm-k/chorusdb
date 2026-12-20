//! # chorusdb-engine
//!
//! A deliberately tiny query engine over content-addressed columnar chunks,
//! plus a seedable generator for a sales-like table.
//!
//! * [`query`] — the query struct, planning (which chunks are needed, using
//!   the manifest's min/max to skip row groups) and execution.
//! * [`datagen`] — the synthetic sales table.
//! * [`rng`] — a small deterministic random number generator (not
//!   cryptographic) shared by the generator, the nodes and the experiments.
#![forbid(unsafe_code)]

pub mod datagen;
pub mod query;
pub mod rng;

pub use query::{
    execute, plan, Agg, AggFn, ChunkRef, ChunkSource, ExecStats, Filter, Plan, Query, QueryError, QueryResult, Row,
    Value,
};
pub use rng::Rng;
