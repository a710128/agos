//! L1 plugin framework contract: manifests, factories, Bot plugins, host, hooks, and registry.
//!
//! Spec: docs/architecture/plugins.md

#![forbid(unsafe_code)]

mod atomic;
mod host;
mod manifest;
mod plugin;
mod registry;

pub use atomic::{atomic_write_file, ensure_data_dir};

pub use agos_domain::{ForkRestore, PluginId, PluginVersion};
pub use host::{
    EnqueueOptions, HookLedgerQuery, OwnBlockQuery, PluginBlockView, PluginDiagnostic, PluginHost,
};
pub use manifest::{
    Capability, PluginError, PluginErrorKind, PluginManifest, PluginOpenCtx, PluginOpenError,
    PluginOpenMode,
};
pub use plugin::{
    BotDeleteCtx, BotPlugin, BotStartupCtx, PluginFactory, PluginFactoryExt, ShutdownCtx,
    ShutdownReason, ThreadHookCtx, ThreadHookRegistrar, ThreadLifecycleCtx,
};
pub use registry::PluginRegistry;

// Re-export thread-facing hook contract types so plugins can implement one contract.
pub use agos_thread::plugin_hooks::{
    BotPluginHealth, CoreBlockProposal, ForkInitResult, ForkPointView, HookOutcome,
    PluginBlockDraft, PluginErrorKind as HookPluginErrorKind, PluginGateDecision, PluginHookResult,
    ProposalSet, ThreadHookMask, ThreadHookStage, ThreadInfoView, ThreadLifecycleEvent,
    ThreadVisibility,
};
