//! Agos client library and CLI binary.
//!
//! Spec: docs/architecture/protocol.md

#![forbid(unsafe_code)]

pub mod cli;
pub mod client;
pub mod reconcile;

pub use cli::{CliError, run_cli};
pub use client::{Client, ClientError, Subscription};
pub use reconcile::{ReconcileResult, event_messages, reconcile_snapshot};
