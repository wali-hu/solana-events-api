//! solana-events-api: a Solana devnet SPL Token transfer/burn indexer with an Axum API.
//!
//! See `docs/SPEC.md` for the rules (R1..R23) this crate implements.

pub mod app;
pub mod config;
pub mod error;
pub mod listener;
pub mod model;
pub mod stats;
pub mod store;
