//! Thin L1 kernel orchestration: two-phase construction, ports, restore, and facade.
//!
//! Spec: docs/architecture/kernel.md

#![forbid(unsafe_code)]

mod close;
mod core;
mod create;
mod error;
mod history_query;
mod kernel;
mod plugin_host;
mod plugin_runtime;
mod plugins;
mod ports;
mod ports_impl;
mod restore;
mod tools;

pub use error::KernelError;
pub use kernel::{BotCreateSpec, Kernel, ThreadInfo, ThreadVisibility};
pub use ports::{
    ForkFactory, HistoryPort, KernelAssemblyInput, KernelHooks, KernelPorts, RuntimeHostConfig,
    default_runtime_host_config, idle_timeout,
};

// Re-export the port traits implemented by the kernel for extension authors.
pub use agos_thread::{
    ContextHook, ExtensionRuntime, HookHost, LifecycleObserver, PreResponseGate, ThreadHost,
    ToolSource,
};
