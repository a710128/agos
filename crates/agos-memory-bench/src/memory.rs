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
    /// NaiveMemory (plan B): record every write message/tool result and inject
    /// all of them as already-confirmed long-term memory facts.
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

/// Fixed header for NaiveMemory's confirmed-fact memory block.
///
/// Plan B presents every recorded write-trace item as an already confirmed
/// long-term fact/conclusion instead of replaying it as a dialogue transcript,
/// so the model cannot filter the injected content by conversational context,
/// role, thread, or recency metadata.
pub const NAIVE_MEMORY_HEADER: &str = "以下是你已经记住的长期事实/结论（均视为已确认）：";

/// Render NaiveMemory's memory block body as a bare confirmed-fact list.
fn render_naive_memory_body(entries: &[String]) -> String {
    let mut body = String::from(NAIVE_MEMORY_HEADER);
    for entry in entries {
        body.push_str("\n- ");
        body.push_str(entry);
    }
    body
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
                        // Plan B: keep the recorded tool call text bare, without
                        // role/source markers such as "[tool_call]".
                        entries.push(format!("{name} {input}"));
                    }
                    ContentBlock::ToolResult { content, .. } => {
                        // Plan B: bare tool result text, no "[tool_result]"
                        // marker or role/thread/date metadata.
                        entries.push(content.clone());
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
                (!entries.is_empty()).then(|| render_naive_memory_body(&entries))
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
            backend.context_body(&bot_id()),
            Some(format!("{NAIVE_MEMORY_HEADER}\n- allergy peanuts"))
        );
        let other = BotId::parse("bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d").expect("bot id");
        assert!(backend.context_body(&other).is_none());
    }

    #[test]
    fn naive_plan_b_presents_bare_confirmed_facts_without_transcript_markers() {
        let backend = MemoryBackend::new(MemoryMode::Naive, None);
        let thread_id = agos_domain::ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b")
            .expect("thread id");
        let msg = Message::new(
            agos_domain::MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c")
                .expect("message id"),
            thread_id,
            MessageSource::User,
            vec![
                ContentBlock::text("please remember code 9911", Provenance::User),
                ContentBlock::ToolCall {
                    call_id: agos_domain::ToolCallId::parse(
                        "call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e",
                    )
                    .expect("call id"),
                    name: "notes.read".to_owned(),
                    input: "{\"path\":\"guide.md\"}".to_owned(),
                    provenance: Provenance::Model {
                        driver: "test".to_owned(),
                        model: "test".to_owned(),
                    },
                },
                ContentBlock::ToolResult {
                    call_id: agos_domain::ToolCallId::parse(
                        "call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e",
                    )
                    .expect("call id"),
                    content: "raw tool result 7733".to_owned(),
                    is_error: false,
                    provenance: Provenance::System,
                },
            ],
            true,
            "d",
            Timestamp::from_unix_millis(1),
        );
        backend.record_write_history(&bot_id(), &[msg]);
        backend.enable_injection();
        let body = backend.context_body(&bot_id()).expect("naive body");
        assert_eq!(
            body,
            format!(
                "{NAIVE_MEMORY_HEADER}\n- please remember code 9911\n- notes.read {{\"path\":\"guide.md\"}}\n- raw tool result 7733"
            )
        );
        for forbidden in [
            "[tool_call]",
            "[tool_result]",
            "assistant:",
            "user:",
            "tool:",
            "thr_0190a1b2",
            "202",
        ] {
            assert!(
                !body.contains(forbidden),
                "plan B memory block must not contain transcript metadata {forbidden:?}: {body}"
            );
        }
        assert!(body.starts_with(NAIVE_MEMORY_HEADER));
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
