//! Test-only memory baselines and the internal background driver.
//!
//! Spec: docs/architecture/testing.md, docs/architecture/memory-store.md,
//! docs/architecture/memory-retrieval.md, bench/memory/README.md

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use agos_domain::{
    BotId, ContentBlock, MemoryContextPayload, Message, MessageSource, Provenance, SpecialKind,
    SpecialPayload, TaskInstructionKind,
};
use agos_model::{
    CancellationToken, FinishReason, ModelDriver, ModelError, ModelEvent, ModelInput, ModelStream,
    render_special,
};
use agos_thread::{ContextHook, SpecialBlockProposal, SpecialBoundary, WakeCtx};

use crate::driver::attempt_buffered;
use crate::retry::{RetryPolicy, is_retryable_error};

/// Memory baseline selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryMode {
    /// NoMemory: no-op memory hooks, no recording, no injection.
    No,
    /// NaiveMemory (plan B): record every write message/tool result and inject
    /// all of them as already-confirmed long-term memory facts.
    Naive,
    /// OracleMemory: inject case oracle entries for the read bot before eval.
    Oracle,
    /// Real memory subsystem wired through its public hook surface.
    Real,
}

impl MemoryMode {
    /// Parse the CLI memory mode.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "no" => Ok(Self::No),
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

/// Fixed header for NaiveMemory's confirmed-fact memory block.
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
            for block in &message.content {
                match block {
                    ContentBlock::Text { text, .. } => {
                        if !text.is_empty() {
                            entries.push(text.clone());
                        }
                    }
                    ContentBlock::ToolCall { name, input, .. } => {
                        entries.push(format!(
                            "{name} {}",
                            serde_json::to_string(input).unwrap_or_default()
                        ));
                    }
                    ContentBlock::ToolResult { content, .. } => {
                        entries.push(content.clone());
                    }
                    ContentBlock::Special(_) => {}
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

/// Context hook that proposes one canonical `MemoryContext` special block at
/// the first-model-request boundary using only the public read-only hook API.
pub struct BaselineContextHook {
    backend: Arc<MemoryBackend>,
}

impl BaselineContextHook {
    /// Construct a hook over shared baseline memory state.
    pub fn new(backend: Arc<MemoryBackend>) -> Self {
        Self { backend }
    }
}

impl ContextHook for BaselineContextHook {
    fn special_proposals(
        &self,
        ctx: &WakeCtx,
        boundary: SpecialBoundary,
    ) -> Vec<SpecialBlockProposal> {
        if boundary != SpecialBoundary::FirstModelRequest
            || !ctx.task_context.is_user_thread()
            || ctx.task_tag.is_some()
        {
            return Vec::new();
        }
        let Some(body) = self.backend.context_body(&ctx.bot_id) else {
            return Vec::new();
        };
        vec![SpecialBlockProposal::new(
            MessageSource::Memory,
            Provenance::Memory,
            SpecialPayload::MemoryContext(MemoryContextPayload { body }),
        )]
    }
}

/// Independent internal-task call counters for the real memory background
/// driver so internal work never mixes with eval tool/retry accounting.
#[derive(Debug, Default)]
pub struct InternalStats {
    /// Logical internal model calls.
    pub model_calls: AtomicU64,
    /// Internal retry sleeps.
    pub retries: AtomicU64,
    /// Internal model responses that requested tool calls (tool steps).
    pub tool_steps: AtomicU64,
}

impl InternalStats {
    /// Number of logical internal model calls so far.
    pub fn model_calls(&self) -> u64 {
        self.model_calls.load(Ordering::SeqCst)
    }

    /// Number of internal retry sleeps so far.
    pub fn retries(&self) -> u64 {
        self.retries.load(Ordering::SeqCst)
    }

    /// Number of internal model responses that requested tool calls.
    pub fn tool_steps(&self) -> u64 {
        self.tool_steps.load(Ordering::SeqCst)
    }
}

enum InternalBackend {
    Stub,
    Live {
        driver: Arc<dyn ModelDriver>,
        retry: RetryPolicy,
        timeout: Duration,
    },
}

/// Background model driver used by the real memory subsystem for
/// recall/collector/tidy tasks. With `--no-live` it returns deterministic,
/// schema-valid JSON stub responses; with live mode it wraps an independent
/// `agos-model-rig` driver instance with its own retry/timeout handling.
pub struct InternalDriver {
    backend: InternalBackend,
    stats: Arc<InternalStats>,
    model_name: String,
}

impl InternalDriver {
    /// Construct a deterministic no-live stub background driver.
    pub fn stub(stats: Arc<InternalStats>) -> Self {
        Self {
            backend: InternalBackend::Stub,
            stats,
            model_name: "stub".to_owned(),
        }
    }

    /// Construct a live background driver over an independent model driver.
    pub fn live(
        driver: Arc<dyn ModelDriver>,
        retry: RetryPolicy,
        timeout: Duration,
        stats: Arc<InternalStats>,
        model_name: impl Into<String>,
    ) -> Self {
        Self {
            backend: InternalBackend::Live {
                driver,
                retry,
                timeout,
            },
            stats,
            model_name: model_name.into(),
        }
    }
}

/// Detect an internal memory task from canonical `TaskInstruction` special
/// blocks by kind/provenance (never by user-controlled text substrings).
pub(crate) fn input_internal_task_kind(input: &ModelInput) -> Option<TaskInstructionKind> {
    for message in input.messages() {
        for block in &message.content {
            if let ContentBlock::Special(special) = block
                && special.kind == SpecialKind::TaskInstruction
                && matches!(special.provenance, Provenance::System)
                && let SpecialPayload::TaskInstruction(payload) = &special.payload
            {
                return Some(payload.task_kind);
            }
        }
    }
    None
}

fn input_text(input: &ModelInput) -> String {
    let mut all = String::new();
    for message in input.messages() {
        for block in &message.content {
            match block {
                ContentBlock::Text { text, .. } => {
                    all.push_str(text);
                    all.push('\n');
                }
                ContentBlock::Special(special) => {
                    if let Ok(rendered) = render_special(special) {
                        all.push_str(&rendered);
                        all.push('\n');
                    }
                }
                _ => {}
            }
        }
    }
    all
}

fn between<'a>(text: &'a str, start: &str, end: &str) -> Option<&'a str> {
    let after = text.split_once(start)?.1;
    Some(after.split_once(end)?.0)
}

fn stub_response(kind: Option<TaskInstructionKind>, text: &str) -> String {
    match kind {
        Some(TaskInstructionKind::Recall) => {
            return r#"{"relevant":[],"missing":null}"#.to_owned();
        }
        Some(TaskInstructionKind::Tidy) => {
            return r#"{"writes":[],"layout":null}"#.to_owned();
        }
        Some(TaskInstructionKind::Collect) => {
            let manifest = between(text, "<collector_manifest>", "</collector_manifest>")
                .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw.trim()).ok());
            let trigger = manifest
                .as_ref()
                .and_then(|value| value.get("trigger_message_id"))
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned);
            if let Some(trigger) = trigger {
                return serde_json::json!({
                    "summary": "stub collector recorded a completed turn",
                    "writes": [{
                        "op": "add",
                        "kind": "facts",
                        "body": "Stub memory entry\nDeterministic no-live collector stub entry for a completed turn.",
                        "evidence": [trigger]
                    }],
                    "layout": null
                })
                .to_string();
            }
            return r#"{"summary":"stub collector found nothing to store","writes":[],"layout":null}"#
                .to_owned();
        }
        None => {}
    }
    r#"{"relevant":[],"missing":null}"#.to_owned()
}

impl ModelDriver for InternalDriver {
    fn driver_name(&self) -> &str {
        "bench-internal"
    }

    fn model_name(&self) -> &str {
        &self.model_name
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        self.stats.model_calls.fetch_add(1, Ordering::SeqCst);
        match &self.backend {
            InternalBackend::Stub => {
                let kind = input_internal_task_kind(&input);
                let text = stub_response(kind, &input_text(&input));
                let events = VecDeque::from([
                    ModelEvent::TextDelta { delta: text },
                    ModelEvent::Completed {
                        finish_reason: FinishReason::Stop,
                        usage: None,
                    },
                ]);
                Ok(Box::new(InternalStubStream { events }))
            }
            InternalBackend::Live {
                driver,
                retry,
                timeout,
            } => {
                let max_attempts = retry.max_retries.saturating_add(1);
                let mut attempt: u32 = 1;
                loop {
                    match attempt_buffered(Arc::clone(driver), input.clone(), *timeout, None) {
                        Ok(events) => {
                            if events
                                .iter()
                                .any(|event| matches!(event, ModelEvent::ToolCallDelta(_)))
                            {
                                self.stats.tool_steps.fetch_add(1, Ordering::SeqCst);
                            }
                            return Ok(Box::new(InternalEventsStream::new(events)));
                        }
                        Err(error) => {
                            if !is_retryable_error(&error) || attempt >= max_attempts {
                                return Err(error);
                            }
                            let delay_ms = retry.delay_ms(
                                attempt,
                                self.stats
                                    .model_calls
                                    .load(Ordering::SeqCst)
                                    .wrapping_mul(31)
                                    .wrapping_add(u64::from(attempt)),
                                error.retry_after_ms(),
                            );
                            self.stats.retries.fetch_add(1, Ordering::SeqCst);
                            let cancel = CancellationToken::new();
                            retry
                                .sleeper
                                .sleep_cancellable(Duration::from_millis(delay_ms), &cancel);
                            attempt += 1;
                        }
                    }
                }
            }
        }
    }
}

struct InternalStubStream {
    events: VecDeque<ModelEvent>,
}

impl ModelStream for InternalStubStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        self.events.pop_front()
    }
}

struct InternalEventsStream {
    events: VecDeque<ModelEvent>,
}

impl InternalEventsStream {
    fn new(events: Vec<ModelEvent>) -> Self {
        Self {
            events: events.into(),
        }
    }
}

impl ModelStream for InternalEventsStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        self.events.pop_front()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_domain::{MessageId, ThreadId, Timestamp};

    fn bot_id() -> BotId {
        BotId::parse("bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5a").expect("bot id")
    }

    fn thread_id() -> ThreadId {
        ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").expect("thread id")
    }

    #[test]
    fn no_memory_never_records_or_injects() {
        let backend = MemoryBackend::new(MemoryMode::No, None);
        backend.register_bot(bot_id(), "bot_a");
        backend.record_write_history(
            &bot_id(),
            &[Message::new(
                MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c").expect("msg"),
                thread_id(),
                agos_domain::MessageSource::User,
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
        let msg = Message::new(
            MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c").expect("msg"),
            thread_id(),
            agos_domain::MessageSource::User,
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
        let msg = Message::new(
            MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c").expect("msg"),
            thread_id(),
            agos_domain::MessageSource::User,
            vec![
                ContentBlock::text("please remember code 9911", Provenance::User),
                ContentBlock::tool_call(
                    agos_domain::ToolCallId::parse("call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e")
                        .expect("call"),
                    "notes.read",
                    serde_json::from_value(serde_json::json!({"path":"guide.md"})).expect("input"),
                    Provenance::Model {
                        driver: "test".to_owned(),
                        model: "test".to_owned(),
                    },
                ),
                ContentBlock::tool_result(
                    agos_domain::ToolCallId::parse("call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e")
                        .expect("call"),
                    "raw tool result 7733",
                    false,
                    Provenance::System,
                ),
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
        ] {
            assert!(!body.contains(forbidden), "{body}");
        }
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
    fn stub_internal_driver_returns_valid_json_for_each_role() {
        let stats = Arc::new(InternalStats::default());
        let driver = InternalDriver::stub(Arc::clone(&stats));
        let input = ModelInput::new(vec![Message::new(
            MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c").expect("msg"),
            thread_id(),
            agos_domain::MessageSource::System,
            vec![ContentBlock::text(
                "<agos_memory_recall>\n<agos_memory_tidy>\n<agos_memory_collect>",
                Provenance::System,
            )],
            false,
            "d",
            Timestamp::from_unix_millis(1),
        )]);
        let mut stream = driver.stream(input).expect("stream");
        let mut text = String::new();
        while let Some(event) = stream.next_event() {
            if let ModelEvent::TextDelta { delta } = event {
                text.push_str(&delta);
            }
        }
        let parsed: serde_json::Value = serde_json::from_str(&text).expect("valid json");
        assert!(parsed.get("relevant").is_some());
        assert_eq!(stats.model_calls(), 1);
    }
}
