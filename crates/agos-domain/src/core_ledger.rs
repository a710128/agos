//! Core-owned hook execution ledger and structured core thread state.
//!
//! Spec: docs/architecture/plugins.md, docs/architecture/persistence.md

use crate::id::MessageId;
use crate::plugin::PluginId;
use crate::special::ToolUnavailableStatus;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;

/// Scope of one core hook ledger execution record.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CoreHookScope {
    /// Thread-scoped execution record (inherited by forks for core-defined stages).
    Thread,
    /// One root turn identified by its effective trigger message.
    RootTurn {
        /// Root-turn trigger message identifier.
        trigger_message_id: MessageId,
    },
    /// One canonical delivered message.
    Message {
        /// Target canonical message identifier.
        message_id: MessageId,
    },
}

impl CoreHookScope {
    /// Stable scope kind token.
    pub const fn kind_str(&self) -> &'static str {
        match self {
            Self::Thread => "thread",
            Self::RootTurn { .. } => "root_turn",
            Self::Message { .. } => "message",
        }
    }

    /// Scope target identifier (`trigger_message_id` or `message_id`), if any.
    pub fn target_id(&self) -> Option<&str> {
        match self {
            Self::Thread => None,
            Self::RootTurn { trigger_message_id } => Some(trigger_message_id.as_str()),
            Self::Message { message_id } => Some(message_id.as_str()),
        }
    }

    /// Row columns `(scope_kind, scope_id)` used by storage projections.
    pub fn columns(&self) -> (&'static str, &str) {
        (self.kind_str(), self.target_id().unwrap_or(""))
    }

    /// Parse row columns into a validated scope.
    pub fn from_columns(kind: &str, id: &str) -> Result<Self, String> {
        match kind {
            "thread" if id.is_empty() => Ok(Self::Thread),
            "thread" => Err("thread scope must have an empty scope id".to_owned()),
            "root_turn" => MessageId::parse(id)
                .map(|trigger_message_id| Self::RootTurn { trigger_message_id })
                .map_err(|error| format!("invalid ledger root_turn trigger id: {error}")),
            "message" => MessageId::parse(id)
                .map(|message_id| Self::Message { message_id })
                .map_err(|error| format!("invalid ledger message id: {error}")),
            other => Err(format!("invalid ledger scope kind {other:?}")),
        }
    }
}

/// Core-defined stage recorded in the execution ledger (once/auto-skip stages only).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoreHookStage {
    /// New root thread initialization (once per thread, inherited by forks).
    ThreadInit,
    /// Fork initialization (once per fork, fork-local).
    ForkInit,
    /// First model request of a root turn (once per root turn).
    FirstModelRequest,
    /// Restart recovery cleanup (once per recovery occurrence).
    RestartRecovery,
    /// Root turn settlement observation (once per root turn).
    TurnSettled,
    /// Thread close observation (once per thread, fork-local).
    ThreadClosed,
    /// Inbox delivery observation (once per delivered message).
    InboxDelivered,
}

impl CoreHookStage {
    /// Stable snake_case wire token.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ThreadInit => "thread_init",
            Self::ForkInit => "fork_init",
            Self::FirstModelRequest => "first_model_request",
            Self::RestartRecovery => "restart_recovery",
            Self::TurnSettled => "turn_settled",
            Self::ThreadClosed => "thread_closed",
            Self::InboxDelivered => "inbox_delivered",
        }
    }

    /// Whether this stage is fork-local (never inherited by a fork).
    pub const fn is_fork_local(self) -> bool {
        matches!(self, Self::ForkInit | Self::ThreadClosed)
    }

    /// Whether this stage is inherited by forks as a Thread-scope ledger record.
    pub const fn inherits_on_fork(self) -> bool {
        matches!(self, Self::ThreadInit)
    }

    /// Whether this stage may appear in a fork init batch.
    pub const fn allowed_in_fork_init(self) -> bool {
        matches!(self, Self::ThreadInit | Self::ForkInit)
    }

    /// Parse a stable snake_case stage token.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "thread_init" => Some(Self::ThreadInit),
            "fork_init" => Some(Self::ForkInit),
            "first_model_request" => Some(Self::FirstModelRequest),
            "restart_recovery" => Some(Self::RestartRecovery),
            "turn_settled" => Some(Self::TurnSettled),
            "thread_closed" => Some(Self::ThreadClosed),
            "inbox_delivered" => Some(Self::InboxDelivered),
            _ => None,
        }
    }
}

impl fmt::Display for CoreHookStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Owner of one ledger record.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CoreHookOwner {
    /// Core lane-owned execution (not an external plugin).
    Core {
        /// Stage owned by the core.
        stage: CoreHookStage,
    },
    /// One registered plugin instance.
    Plugin {
        /// Plugin identifier token.
        plugin_id: String,
    },
}

impl CoreHookOwner {
    /// Stable owner kind token.
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::Core { .. } => "core",
            Self::Plugin { .. } => "plugin",
        }
    }

    /// Stable owner id token (core stage token or plugin id).
    pub fn id(&self) -> &str {
        match self {
            Self::Core { stage } => stage.as_str(),
            Self::Plugin { plugin_id } => plugin_id.as_str(),
        }
    }

    /// Row columns `(owner_kind, owner_id)` used by storage projections.
    pub fn columns(&self) -> (&'static str, &str) {
        (self.kind(), self.id())
    }

    /// Parse row columns into a validated owner.
    pub fn from_columns(kind: &str, id: &str) -> Result<Self, String> {
        match kind {
            "core" => CoreHookStage::parse(id)
                .map(|stage| Self::Core { stage })
                .ok_or_else(|| format!("invalid core owner stage {id:?}")),
            "plugin" => {
                PluginId::new(id.to_owned()).map_err(|error| error.to_string())?;
                Ok(Self::Plugin {
                    plugin_id: id.to_owned(),
                })
            }
            other => Err(format!("invalid ledger owner kind {other:?}")),
        }
    }

    /// Validate owner shape and plugin id token.
    pub fn validate(&self) -> Result<(), String> {
        match self {
            Self::Core { stage } => {
                let _ = stage;
                Ok(())
            }
            Self::Plugin { plugin_id } => PluginId::new(plugin_id.as_str())
                .map(|_| ())
                .map_err(|error| error.to_string()),
        }
    }
}

/// Core-derived outcome of one hook execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoreHookOutcome {
    /// Plugin returned no block/proposal for this stage.
    Empty,
    /// Plugin proposed and core accepted/appended one or more blocks.
    Appended,
    /// Pre-response gate proceeded immediately.
    GateProceed,
    /// Pre-response gate suspended activation with a gate id.
    GatePending,
    /// Observation stage executed without block output.
    Observed,
    /// Hook failed or panicked; isolated and recorded to prevent retry duplicates.
    Failed,
}

impl CoreHookOutcome {
    /// Stable snake_case wire token.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Empty => "empty",
            Self::Appended => "appended",
            Self::GateProceed => "gate_proceed",
            Self::GatePending => "gate_pending",
            Self::Observed => "observed",
            Self::Failed => "failed",
        }
    }
}

impl CoreHookOutcome {
    /// Parse a stable snake_case outcome token.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "empty" => Some(Self::Empty),
            "appended" => Some(Self::Appended),
            "gate_proceed" => Some(Self::GateProceed),
            "gate_pending" => Some(Self::GatePending),
            "observed" => Some(Self::Observed),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }
}

impl fmt::Display for CoreHookOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One core execution ledger record (`thread.hook_executed` payload and
/// `thread_hook_ledger` projection row).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoreHookExecution {
    /// Ledger scope.
    pub scope: CoreHookScope,
    /// Execution owner.
    pub owner: CoreHookOwner,
    /// Core-defined stage.
    pub stage: CoreHookStage,
    /// Core-defined occurrence (0 for normal once stages; recovery episode for RestartRecovery).
    #[serde(default)]
    pub occurrence: u32,
    /// Core-derived outcome enum.
    pub outcome: CoreHookOutcome,
    /// Canonical block message references produced by this owner at this execution, in order.
    #[serde(default)]
    pub block_ids: Vec<MessageId>,
}

/// Alias matching event payload naming conventions.
pub type ThreadHookExecutedPayload = CoreHookExecution;

impl CoreHookExecution {
    /// Construct and validate one ledger record.
    pub fn new(
        scope: CoreHookScope,
        owner: CoreHookOwner,
        stage: CoreHookStage,
        occurrence: u32,
        outcome: CoreHookOutcome,
        block_ids: Vec<MessageId>,
    ) -> Result<Self, String> {
        let record = Self {
            scope,
            owner,
            stage,
            occurrence,
            outcome,
            block_ids,
        };
        record.validate()?;
        Ok(record)
    }

    /// Whether this record is inherited by forks (Thread scope core stages).
    pub fn inherits_on_fork(&self) -> bool {
        matches!(self.scope, CoreHookScope::Thread) && self.stage.inherits_on_fork()
    }

    /// Validate stage/owner/scope/block reference rules.
    pub fn validate(&self) -> Result<(), String> {
        self.owner.validate()?;
        if let CoreHookOwner::Core { stage } = &self.owner
            && *stage != self.stage
        {
            return Err(format!(
                "core owner stage {stage} does not match record stage {}",
                self.stage
            ));
        }
        match self.stage {
            CoreHookStage::ThreadInit | CoreHookStage::ForkInit => {
                if !matches!(self.scope, CoreHookScope::Thread) {
                    return Err(format!(
                        "stage {} only allows Thread scope",
                        self.stage.as_str()
                    ));
                }
            }
            CoreHookStage::TurnSettled
            | CoreHookStage::FirstModelRequest
            | CoreHookStage::RestartRecovery => {
                if !matches!(self.scope, CoreHookScope::RootTurn { .. }) {
                    return Err(format!(
                        "stage {} requires RootTurn scope",
                        self.stage.as_str()
                    ));
                }
            }
            CoreHookStage::ThreadClosed => {
                if !matches!(self.scope, CoreHookScope::Thread) {
                    return Err("ThreadClosed requires Thread scope".to_owned());
                }
            }
            CoreHookStage::InboxDelivered => {
                if !matches!(self.scope, CoreHookScope::Message { .. }) {
                    return Err("InboxDelivered requires Message scope".to_owned());
                }
            }
        }
        if self.occurrence != 0 && self.stage != CoreHookStage::RestartRecovery {
            return Err(format!(
                "stage {} requires occurrence 0",
                self.stage.as_str()
            ));
        }
        let block_stage = matches!(
            self.stage,
            CoreHookStage::ThreadInit
                | CoreHookStage::ForkInit
                | CoreHookStage::FirstModelRequest
                | CoreHookStage::RestartRecovery
        );
        let observation_stage = matches!(
            self.stage,
            CoreHookStage::TurnSettled
                | CoreHookStage::ThreadClosed
                | CoreHookStage::InboxDelivered
        );
        if block_stage {
            if !matches!(
                self.outcome,
                CoreHookOutcome::Empty | CoreHookOutcome::Appended | CoreHookOutcome::Failed
            ) {
                return Err(format!(
                    "stage {} does not allow outcome {}",
                    self.stage.as_str(),
                    self.outcome.as_str()
                ));
            }
        } else if observation_stage
            && !matches!(
                self.outcome,
                CoreHookOutcome::Observed | CoreHookOutcome::Failed
            )
        {
            return Err(format!(
                "observation stage {} does not allow outcome {}",
                self.stage.as_str(),
                self.outcome.as_str()
            ));
        }
        if matches!(self.outcome, CoreHookOutcome::Appended) {
            if self.block_ids.is_empty() {
                return Err("Appended outcome requires at least one block id".to_owned());
            }
        } else if !self.block_ids.is_empty() {
            return Err(format!(
                "outcome {} must not carry block ids",
                self.outcome.as_str()
            ));
        }
        if self.block_ids.iter().any(|id| id.as_str().is_empty()) {
            return Err("block ids must not be empty".to_owned());
        }
        Ok(())
    }
}

/// Core-owned structured permissions state (not a generic plugin key/value).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CorePermissionsState {
    /// Allowed visible tool names.
    pub allowed: Vec<String>,
    /// Forbidden visible tool names.
    pub forbidden: Vec<String>,
    /// Whether the permission block has been applied.
    pub applied: bool,
}

/// Core-owned structured ToolUnavailable state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoreToolUnavailableState {
    /// Current status.
    pub status: ToolUnavailableStatus,
    /// Tools named in the latest notice.
    pub tools: Vec<String>,
    /// Content digest of the detected reference signature.
    pub digest: String,
}

/// Core-owned structured thread state persisted in `thread_core_state`.
///
/// Only core-defined fields exist; plugins have no access to write this state.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoreThreadState {
    /// Applied permission fingerprint state, if restricted.
    #[serde(default)]
    pub permissions: Option<CorePermissionsState>,
    /// Latest unavailable-tool signature state, if any.
    #[serde(default)]
    pub tool_unavailable: Option<CoreToolUnavailableState>,
    /// Mapping from user message id to attached ErrorContext message id (Message scope state).
    #[serde(default)]
    pub error_context_attached: BTreeMap<MessageId, MessageId>,
    /// Core-owned recovery occurrence counters keyed by effective root trigger message.
    #[serde(default)]
    pub restart_recovery: BTreeMap<MessageId, u32>,
}

impl CoreThreadState {
    /// Construct empty core state.
    pub fn new() -> Self {
        Self::default()
    }

    /// Return the Thread-scope inheritable subset for fork init.
    ///
    /// Root-turn recovery counters and message-scoped error-context mapping are
    /// fork-local and never inherited.
    pub fn for_fork(&self) -> Self {
        Self {
            permissions: self.permissions.clone(),
            tool_unavailable: self.tool_unavailable.clone(),
            error_context_attached: BTreeMap::new(),
            restart_recovery: BTreeMap::new(),
        }
    }

    /// Whether the state carries no core fields.
    pub fn is_empty(&self) -> bool {
        self.permissions.is_none()
            && self.tool_unavailable.is_none()
            && self.error_context_attached.is_empty()
            && self.restart_recovery.is_empty()
    }

    /// Validate structured core state bounds and tokens.
    pub fn validate(&self) -> Result<(), String> {
        if let Some(permissions) = &self.permissions {
            let mut seen = std::collections::BTreeSet::new();
            for name in permissions
                .allowed
                .iter()
                .chain(permissions.forbidden.iter())
            {
                if name.is_empty() {
                    return Err("core permissions tool name must not be empty".to_owned());
                }
                if !seen.insert(name.as_str()) {
                    return Err(format!("duplicate core permissions tool {name:?}"));
                }
            }
        }
        if let Some(unavailable) = &self.tool_unavailable {
            let mut seen = std::collections::BTreeSet::new();
            for name in &unavailable.tools {
                if name.is_empty() {
                    return Err("core tool_unavailable tool name must not be empty".to_owned());
                }
                if !seen.insert(name.as_str()) {
                    return Err(format!("duplicate core tool_unavailable tool {name:?}"));
                }
            }
            if unavailable.digest.is_empty() && !unavailable.tools.is_empty() {
                return Err("core tool_unavailable digest must not be empty".to_owned());
            }
        }
        for (user_message, context_message) in &self.error_context_attached {
            if user_message.as_str().is_empty() || context_message.as_str().is_empty() {
                return Err("core error_context targets must not be empty".to_owned());
            }
        }
        for trigger in self.restart_recovery.keys() {
            if trigger.as_str().is_empty() {
                return Err("core recovery trigger must not be empty".to_owned());
            }
        }
        Ok(())
    }
}

/// `thread.core_state_updated` payload carrying the full validated core state snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadCoreStateUpdatedPayload {
    /// Complete core-owned structured state after this batch.
    pub state: CoreThreadState,
}

impl ThreadCoreStateUpdatedPayload {
    /// Construct and validate a core-state update payload.
    pub fn new(state: CoreThreadState) -> Result<Self, String> {
        state.validate()?;
        Ok(Self { state })
    }
}
