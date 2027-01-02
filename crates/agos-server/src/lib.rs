//! Product composition root, UDS JSON-RPC server, and EventHub.
//!
//! Spec: docs/architecture/protocol.md

#![forbid(unsafe_code)]

pub mod adapters;
pub mod composition;
pub mod config;
pub mod hub;
pub mod server;

pub use composition::{Composition, ServerBuilder, ServerError};
pub use config::{
    ConfigError, MemorySettings, ModelEndpointConfig, ModelKind, ModelsConfig, PluginsSettings,
    PoolConfig, RuntimeSettings, SchedulerSettings, ServerConfig, SocketConfig, ToolsSettings,
};
pub use server::Server;
