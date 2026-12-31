//! Test-only memory baselines wired through Thread context hooks.
//!
//! Spec: docs/architecture/memory-store.md, docs/architecture/memory-retrieval.md,
//! docs/architecture/repository.md
//!
//! None of these baselines modify Thread state. They only record observed
//! canonical write histories through runner-visible Thread reads and inject
//! one memory special block through the public `ContextHook::inject_context`
//! boundary.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use agos_domain::{BotId, ContentBlock, Message, MessageSource, Provenance};
use agos_kernel::HookHost;
use agos_model::render_memory_context;
use agos_thread::{ContextContribution, ContextHook, WakeContext};

/// Memory baseline selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryMode {
    /// NoMemory: no-op hooks, no recording, no injection.
    No,
    /// NaiveMemory: record every write message/tool result and inject all of it.
    Naive,
    /// OracleMemory: inject case oracle entries for the read bot before eval.
    Oracle,
    /// Real memory placeholder (M3 not implemented).
    Real,
}

impl MemoryMode {
    /// Parse the CLI memory mode.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "no" | "none" => Ok(Self::No),
            "naive" => Ok(Self::Naive),
            "oracle" => Ok(Self::Oracle),
            "real" => Ok(Self::Real),
            other => Err(format!(
                "invalid memory mode {other:?}: expected no, naive, oracle, or real"
            )),
        }
    }

    /// Stable report and CLI label.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::No => "no",
            Self::Naive => "naive",
            Self::Oracle => "oracle",
            Self::Real => "real",
        }
    }
}

/// Clear diagnostic returned by `--memory real` before M3 lands.
pub const REAL_MEMORY_UNAVAILABLE: &str = "real memory not available (M3 not implemented): crates/agos-bot/src/memory/hooks.rs is only a placeholder and exposes no constructible ContextHook/ToolHook/LifecycleHook; wire the real memory hooks there and register them through KernelConfig::with_context_hook / with_tool_hook / with_lifecycle_hook (public kernel injection API) once M3 is implemented";

/// Explicit real-memory wiring placeholder.
pub fn connect_real_memory() -> Result<(), String> {
    Err(REAL_MEMORY_UNAVAILABLE.to_owned())
}

/// Shared memory state for one isolated case run.
pub struct MemoryBackend {
    mode: MemoryMode,
    naive_entries: Mutex<BTreeMap<BotId, Vec<String>>>,
    oracle_entries: BTreeMap<String, Vec<String>>,
    bot_keys: Mutex<BTreeMap<BotId, String>>,
    injection_enabled: AtomicBool,
}

impl MemoryBackend {
    /// Construct a baseline memory backend for one case.
    pub fn new(mode: MemoryMode, oracle_memory: Option<&BTreeMap<String, Vec<String>>>) -> Self {
        Self {
            mode,
            naive_entries: Mutex::new(BTreeMap::new()),
            oracle_entries: oracle_memory.cloned().unwrap_or_default(),
            bot_keys: Mutex::new(BTreeMap::new()),
            injection_enabled: AtomicBool::new(false),
        }
    }

    /// Map one runtime Bot id to its case bot key.
    pub fn register_bot(&self, bot_id: BotId, case_key: &str) {
        self.bot_keys
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(bot_id, case_key.to_owned());
    }

    /// Enable read-phase memory block injection.
    pub fn enable_injection(&self) {
        self.injection_enabled.store(true, Ordering::SeqCst);
    }

    /// Record write trace canonical history for NaiveMemory only.
    pub fn record_write_history(&self, bot_id: &BotId, messages: &[Message]) {
        if self.mode != MemoryMode::Naive {
            return;
        }
        let mut entries = Vec::new();
        for message in messages {
            for block in message.content() {
                match block {
                    ContentBlock::Text { text, .. } => {
                        if !text.is_empty() {
                            entries.push(text.clone());
                        }
                    }
                    ContentBlock::ToolCall { name, input, .. } => {
                        entries.push(format!("[tool_call] {name} {input}"));
                    }
                    ContentBlock::ToolResult { content, .. } => {
                        entries.push(format!("[tool_result] {content}"));
                    }
                    _ => {}
                }
            }
        }
        if entries.is_empty() {
            return;
        }
        self.naive_entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(bot_id.clone())
            .or_default()
            .extend(entries);
    }

    /// Return the memory special-block body for one bot wake, if any.
    pub fn context_body(&self, bot_id: &BotId) -> Option<String> {
        if !self.injection_enabled.load(Ordering::SeqCst) {
            return None;
        }
        match self.mode {
            MemoryMode::No | MemoryMode::Real => None,
            MemoryMode::Naive => {
                let entries = self
                    .naive_entries
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .get(bot_id)
                    .cloned()
                    .unwrap_or_default();
                (!entries.is_empty()).then(|| entries.join("\n"))
            }
            MemoryMode::Oracle => {
                let key = self
                    .bot_keys
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .get(bot_id)
                    .cloned()?;
                let entries = self.oracle_entries.get(&key)?;
                (!entries.is_empty()).then(|| entries.join("\n"))
            }
        }
    }

    /// Current baseline mode.
    pub const fn mode(&self) -> MemoryMode {
        self.mode
    }
}

/// Context hook that appends one `memory_context` block at the model
/// projection tail using only the public hook boundary.
pub struct MemoryContextHook {
    backend: Arc<MemoryBackend>,
}

impl MemoryContextHook {
    /// Construct a hook over shared baseline memory state.
    pub fn new(backend: Arc<MemoryBackend>) -> Self {
        Self { backend }
    }
}

impl ContextHook for MemoryContextHook {
    fn inject_context(&self, ctx: &WakeContext, host: &dyn HookHost) -> Vec<ContextContribution> {
        let Some(body) = self.backend.context_body(&ctx.bot_id) else {
            return Vec::new();
        };
        let message = Message::new(
            host.ids().next_message_id(),
            ctx.thread_id.clone(),
            MessageSource::Memory,
            vec![ContentBlock::text(
                render_memory_context(&body),
                Provenance::Memory,
            )],
            false,
            format!("memory_context_{}", ctx.turn_id),
            host.now(),
        );
        vec![ContextContribution { message }]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_domain::Timestamp;

    fn bot_id() -> BotId {
        BotId::parse("bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5a").expect("bot id")
    }

    #[test]
    fn no_memory_never_records_or_injects() {
        let backend = MemoryBackend::new(MemoryMode::No, None);
        backend.register_bot(bot_id(), "bot_a");
        backend.record_write_history(
            &bot_id(),
            &[Message::new(
                agos_domain::MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c")
                    .expect("message id"),
                agos_domain::ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b")
                    .expect("thread id"),
                MessageSource::User,
                vec![ContentBlock::text("secret", Provenance::User)],
                true,
                "d",
                Timestamp::from_unix_millis(1),
            )],
        );
        backend.enable_injection();
        assert!(backend.context_body(&bot_id()).is_none());
    }

    #[test]
    fn naive_memory_records_verbatim_and_injects_by_bot() {
        let backend = MemoryBackend::new(MemoryMode::Naive, None);
        let thread_id = agos_domain::ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b")
            .expect("thread id");
        let msg = Message::new(
            agos_domain::MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c")
                .expect("message id"),
            thread_id,
            MessageSource::User,
            vec![ContentBlock::text("allergy peanuts", Provenance::User)],
            true,
            "d",
            Timestamp::from_unix_millis(1),
        );
        backend.record_write_history(&bot_id(), &[msg]);
        backend.enable_injection();
        assert_eq!(
            backend.context_body(&bot_id()).as_deref(),
            Some("allergy peanuts")
        );
        let other = BotId::parse("bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d").expect("bot id");
        assert!(backend.context_body(&other).is_none());
    }

    #[test]
    fn oracle_memory_uses_case_bot_key_entries() {
        let oracle = BTreeMap::from([("bot_a".to_owned(), vec!["fact 1".to_owned()])]);
        let backend = MemoryBackend::new(MemoryMode::Oracle, Some(&oracle));
        backend.register_bot(bot_id(), "bot_a");
        backend.enable_injection();
        assert_eq!(backend.context_body(&bot_id()).as_deref(), Some("fact 1"));
    }

    #[test]
    fn real_memory_fails_with_clear_reason() {
        let error = connect_real_memory().expect_err("real memory unavailable");
        assert!(error.contains("real memory not available (M3 not implemented)"));
        assert!(error.contains("agos-bot/src/memory/hooks.rs"));
    }
}
