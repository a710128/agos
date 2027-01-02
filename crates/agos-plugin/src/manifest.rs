//! Plugin manifest, capabilities, open mode/context, and errors.

use agos_domain::{BotId, JsonValue, PluginId, PluginVersion, SpecialKind, Timestamp};
pub use agos_thread::plugin_hooks::{PluginError, PluginErrorKind};
use std::collections::BTreeSet;
use std::sync::Arc;

/// Capability declared by a plugin manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Capability {
    /// Contributes Bot-level static system sections.
    SystemPrompt,
    /// Contributes Bot-level static tool source definitions.
    ToolProvider,
    /// May propose canonical special blocks.
    SpecialBlocks,
    /// Registers thread lifecycle hooks.
    ThreadHooks,
    /// Controls pre-response gate activation.
    PreResponseGate,
    /// Creates owned internal task threads.
    InternalTasks,
    /// Uses background workers/timers.
    BackgroundWork,
    /// Uses per-Bot plugin data directory.
    BotData,
    /// Reserved compaction capability (v0 registration is rejected as unsupported).
    Compaction,
}

impl Capability {
    /// Stable lowercase token.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SystemPrompt => "system_prompt",
            Self::ToolProvider => "tool_provider",
            Self::SpecialBlocks => "special_blocks",
            Self::ThreadHooks => "thread_hooks",
            Self::PreResponseGate => "pre_response_gate",
            Self::InternalTasks => "internal_tasks",
            Self::BackgroundWork => "background_work",
            Self::BotData => "bot_data",
            Self::Compaction => "compaction",
        }
    }
}

/// Static plugin manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginManifest {
    /// Stable plugin identifier.
    pub id: PluginId,
    /// Plugin semantic version.
    pub version: PluginVersion,
    /// Declared capabilities.
    pub capabilities: BTreeSet<Capability>,
    /// Core block kinds this plugin may propose.
    pub allowed_core_blocks: BTreeSet<SpecialKind>,
}

impl PluginManifest {
    /// Construct a manifest.
    pub fn new(
        id: PluginId,
        version: PluginVersion,
        capabilities: BTreeSet<Capability>,
        allowed_core_blocks: BTreeSet<SpecialKind>,
    ) -> Self {
        Self {
            id,
            version,
            capabilities,
            allowed_core_blocks,
        }
    }

    /// Validate id/version/capabilities for v0 registration rules.
    pub fn validate(&self) -> Result<(), PluginError> {
        PluginId::new(self.id.as_str())
            .map_err(|error| PluginError::invalid_config(error.to_string()))?;
        if self.capabilities.contains(&Capability::Compaction) {
            return Err(PluginError::unsupported_capability(
                "Capability::Compaction is reserved and unsupported in v0",
            ));
        }
        if self.allowed_core_blocks.contains(&SpecialKind::Plugin) {
            return Err(PluginError::invalid_config(
                "SpecialKind::Plugin is not allowed in allowed_core_blocks; use PluginBlockDraft",
            ));
        }
        if !self.capabilities.contains(&Capability::SpecialBlocks)
            && !self.allowed_core_blocks.is_empty()
        {
            return Err(PluginError::invalid_config(
                "allowed_core_blocks requires SpecialBlocks capability",
            ));
        }
        Ok(())
    }
}

/// Error returned by `PluginFactory::open`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PluginOpenError {
    /// Registration/version/config/core-contract failure (fail-closed).
    Fatal(PluginError),
    /// Plugin business data unavailable/corrupt/old schema (only this plugin degrades).
    Degraded(PluginError),
}

impl PluginOpenError {
    /// Whether this open error is fatal.
    pub fn is_fatal(&self) -> bool {
        matches!(self, Self::Fatal(_))
    }

    /// Borrow the underlying plugin error.
    pub fn error(&self) -> &PluginError {
        match self {
            Self::Fatal(error) | Self::Degraded(error) => error,
        }
    }
}

impl std::fmt::Display for PluginOpenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Fatal(error) => write!(f, "fatal plugin open error: {error}"),
            Self::Degraded(error) => write!(f, "degraded plugin open error: {error}"),
        }
    }
}

impl std::error::Error for PluginOpenError {}

/// Mode of plugin instance open.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PluginOpenMode {
    /// New Bot creation.
    Create,
    /// Restore existing Bot registration.
    Restore,
    /// Dynamic registration on an existing Bot.
    RegisterExisting,
}

impl PluginOpenMode {
    /// Stable token.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Restore => "restore",
            Self::RegisterExisting => "register_existing",
        }
    }
}

/// Context passed to `PluginFactory::open`.
pub struct PluginOpenCtx {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Validated plugin configuration.
    pub config: JsonValue,
    /// Per-plugin controlled host.
    pub host: Arc<dyn crate::PluginHost>,
    /// Open mode.
    pub mode: PluginOpenMode,
    /// Whether this Bot had any prior registration record for this plugin id.
    pub had_prior_registration: bool,
    /// Injected timestamp.
    pub now: Timestamp,
}

impl std::fmt::Debug for PluginOpenCtx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PluginOpenCtx")
            .field("bot_id", &self.bot_id)
            .field("config", &self.config)
            .field("mode", &self.mode)
            .field("had_prior_registration", &self.had_prior_registration)
            .field("now", &self.now)
            .finish()
    }
}
