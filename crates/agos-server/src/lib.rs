//! Agos L2 server library: composition root, configuration, lifecycle, UDS
//! transport, and protocol dispatch over the L1 kernel.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/protocol.md

#![forbid(unsafe_code)]

mod composition;
mod config;
mod errors;
mod hub;
mod id;
mod logging;
mod outbound;
mod server;

pub use config::{CliArgs, ConfigError, EnvVars, LogLevel, ServerConfig, parse_cli_args};
pub use logging::Logger;
pub use server::{Server, ServerError, ServerPorts};
