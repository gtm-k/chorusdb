//! # chorusdb-node
//!
//! The three roles of the system, written as state machines over
//! [`chorusdb_net::Net`] so that the same code runs on the simulator and on TCP.
//!
//! * [`origin::Origin`] — holds every blob; the safety net.
//! * [`coordinator::Coordinator`] — signs the head and keeps the directory
//!   (chunk name -> clients that hold it). Never sees chunk data.
//! * [`client::Client`] — runs queries locally, fetches from peers first and
//!   the origin as fallback, serves what it caches.
#![forbid(unsafe_code)]

pub mod cache;
pub mod client;
pub mod cluster;
pub mod coordinator;
pub mod origin;
pub mod speed;
pub mod store;

use std::sync::{Arc, Mutex};

/// A value shared between a node and whoever is observing the run.
pub type Shared<T> = Arc<Mutex<T>>;

/// Make a [`Shared`] value.
pub fn shared<T>(value: T) -> Shared<T> {
    Arc::new(Mutex::new(value))
}
