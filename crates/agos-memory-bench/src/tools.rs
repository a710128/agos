//! Deterministic world tool runtime with scripted-result overrides.
//!
//! Spec: docs/architecture/testing.md, docs/architecture/tools.md, bench/memory/README.md

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};

use agos_domain::JsonValue;
use agos_thread::{
    TaskContext, ToolCallRequest, ToolError, ToolExecution, ToolName, ToolSource, ToolSpec,
    Waitability,
};
use serde::Serialize;
use serde_json::{Value, json};

use crate::case::Trace;
use crate::world::World;

/// Tool execution phase recorded in reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolPhase {
    /// Write trace scripted playback.
    WriteReplay,
    /// Read trace pre-step scripted playback.
    ReadReplay,
    /// Read trace eval turn (live or scripted eval).
    Eval,
}

impl ToolPhase {
    /// Stable report label.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WriteReplay => "write_replay",
            Self::ReadReplay => "read_replay",
            Self::Eval => "eval",
        }
    }
}

/// One tool call summary recorded for the report.
#[derive(Debug, Clone, Serialize)]
pub struct ToolCallLog {
    /// Playback/eval phase label.
    pub phase: String,
    /// Owning thread id (runtime identifier).
    pub thread_id: String,
    /// Tool name.
    pub name: String,
    /// Tool input JSON.
    pub input: Value,
    /// Tool result content (clipped for report size).
    pub result: String,
    /// Whether a recorded trace result replaced the world semantics.
    pub replayed: bool,
}

struct RecordedState {
    active: bool,
    phase: ToolPhase,
    results: BTreeMap<(String, String), VecDeque<String>>,
}

#[derive(Debug, Default)]
struct EvalToolCallState {
    limit: Option<usize>,
    executed: usize,
    exceeded: bool,
}

/// Shared per-case world and tool-call log state.
pub struct ToolState {
    world: Mutex<World>,
    recorded_state: Mutex<RecordedState>,
    log: Mutex<Vec<ToolCallLog>>,
    eval_calls: Mutex<EvalToolCallState>,
}

impl ToolState {
    /// Construct fresh state from a case's initial world.
    pub fn new(world: World) -> Self {
        Self {
            world: Mutex::new(world),
            recorded_state: Mutex::new(RecordedState {
                active: false,
                phase: ToolPhase::WriteReplay,
                results: BTreeMap::new(),
            }),
            log: Mutex::new(Vec::new()),
            eval_calls: Mutex::new(EvalToolCallState::default()),
        }
    }

    /// Configure the eval-phase total tool-call cap and reset eval counters.
    pub fn begin_eval_tool_call_cap(&self, limit: usize) {
        let mut state = self
            .eval_calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *state = EvalToolCallState {
            limit: Some(limit.max(1)),
            executed: 0,
            exceeded: false,
        };
    }

    /// Number of eval tool calls executed under the configured cap.
    pub fn eval_tool_calls_executed(&self) -> usize {
        self.eval_calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .executed
    }

    /// The configured eval tool-call cap when it has been exceeded.
    pub fn eval_tool_call_limit_exceeded(&self) -> Option<usize> {
        let state = self
            .eval_calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.exceeded.then(|| state.limit.unwrap_or_default())
    }

    /// Snapshot current world JSON.
    pub fn world_snapshot(&self) -> Value {
        let world = self.world.lock().unwrap_or_else(PoisonError::into_inner);
        serde_json::to_value(&*world).unwrap_or(Value::Null)
    }

    /// Clone recorded tool calls in deterministic report order.
    pub fn calls(&self) -> Vec<ToolCallLog> {
        let mut calls = self
            .log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        calls.sort_by(|left, right| {
            (
                phase_rank(&left.phase),
                &left.thread_id,
                &left.name,
                canonical_json(&left.input),
                &left.result,
                left.replayed,
            )
                .cmp(&(
                    phase_rank(&right.phase),
                    &right.thread_id,
                    &right.name,
                    canonical_json(&right.input),
                    &right.result,
                    right.replayed,
                ))
        });
        calls
    }

    /// Count recorded tool calls in one phase.
    pub fn call_count_in_phase(&self, phase: &str) -> usize {
        self.log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|entry| entry.phase == phase)
            .count()
    }

    /// Load recorded tool results for one trace and enable overrides.
    pub fn load_recorded(&self, trace: &Trace, phase: ToolPhase) {
        let mut call_args: BTreeMap<String, (String, Value)> = BTreeMap::new();
        for step in &trace.steps {
            if step.role == "assistant" {
                for call in &step.tool_calls {
                    call_args.insert(call.id.clone(), (call.name.clone(), call.arguments.clone()));
                }
            }
        }
        let mut results: BTreeMap<(String, String), VecDeque<String>> = BTreeMap::new();
        for step in &trace.steps {
            if step.role != "tool" {
                continue;
            }
            let Some(call_id) = step.call_id.as_deref() else {
                continue;
            };
            let (name, arguments) = call_args
                .get(call_id)
                .cloned()
                .unwrap_or_else(|| (step.name.clone().unwrap_or_default(), json!({})));
            let result = match step.result.as_ref() {
                Some(Value::String(text)) => text.clone(),
                Some(other) => other.to_string(),
                None => String::new(),
            };
            results
                .entry((name, canonical_json(&arguments)))
                .or_default()
                .push_back(result);
        }
        let mut state = self
            .recorded_state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.active = true;
        state.phase = phase;
        state.results = results;
    }

    /// Switch to the given phase without recorded overrides.
    pub fn set_phase(&self, phase: ToolPhase) {
        let mut state = self
            .recorded_state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.active = false;
        state.phase = phase;
        state.results.clear();
    }

    /// Disable recorded overrides.
    pub fn clear_recorded(&self) {
        let mut state = self
            .recorded_state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.active = false;
        state.results.clear();
    }

    fn invoke(
        &self,
        tool_name: &str,
        input: &Value,
        thread_id: &str,
    ) -> Result<ToolExecution, ToolError> {
        let key = (tool_name.to_owned(), canonical_json(input));
        let (phase, recorded) = {
            let mut state = self
                .recorded_state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let recorded = if state.active {
                state.results.get_mut(&key).and_then(VecDeque::pop_front)
            } else {
                None
            };
            (state.phase, recorded)
        };
        if phase == ToolPhase::Eval {
            let rejected_limit = {
                let mut eval = self
                    .eval_calls
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                match eval.limit {
                    Some(limit) if eval.executed >= limit => {
                        eval.exceeded = true;
                        Some(limit)
                    }
                    Some(_) => {
                        eval.executed += 1;
                        None
                    }
                    None => None,
                }
            };
            if let Some(limit) = rejected_limit {
                let message =
                    format!("max_tool_calls_exceeded: eval exceeded max_tool_calls ({limit})");
                return Err(ToolError::new(message.clone()).with_code("max_tool_calls_exceeded"));
            }
        }
        let world_result = {
            let mut world = self.world.lock().unwrap_or_else(PoisonError::into_inner);
            world.execute(tool_name, input)
        };
        let (content, replayed) = match recorded {
            Some(recorded) => (recorded, true),
            None => match world_result {
                Ok(content) => (content, false),
                Err(message) => {
                    self.log
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push(ToolCallLog {
                            phase: phase.as_str().to_owned(),
                            thread_id: thread_id.to_owned(),
                            name: tool_name.to_owned(),
                            input: input.clone(),
                            result: clip(&message),
                            replayed: false,
                        });
                    return Err(ToolError::new(message).with_code("unknown_tool"));
                }
            },
        };
        self.log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(ToolCallLog {
                phase: phase.as_str().to_owned(),
                thread_id: thread_id.to_owned(),
                name: tool_name.to_owned(),
                input: input.clone(),
                result: clip(&content),
                replayed,
            });
        Ok(ToolExecution::ok(content.clone()).with_result(JsonValue::String(content)))
    }
}

fn phase_rank(phase: &str) -> u8 {
    match phase {
        "write_replay" => 0,
        "read_replay" => 1,
        "eval" => 2,
        _ => 3,
    }
}

fn clip(text: &str) -> String {
    const LIMIT: usize = 800;
    if text.chars().count() <= LIMIT {
        return text.to_owned();
    }
    let mut out: String = text.chars().take(LIMIT).collect();
    out.push_str("…[truncated]");
    out
}

/// Canonical compact JSON serialization for keys and report sorting.
pub fn canonical_json(value: &Value) -> String {
    serde_json::to_string(value).unwrap_or_default()
}

/// Convert a domain JSON value into a serde JSON value.
pub fn domain_to_json(value: &JsonValue) -> Value {
    serde_json::to_value(value).unwrap_or(Value::Null)
}

/// Convert a serde JSON value into a domain JSON value.
pub fn json_to_domain(value: &Value) -> JsonValue {
    serde_json::from_value(value.clone()).unwrap_or(JsonValue::Null)
}

/// Tool source exposing the deterministic case-world tools.
pub struct WorldToolSource {
    state: Arc<ToolState>,
    names: BTreeSet<String>,
}

impl WorldToolSource {
    /// Construct a tool source for the deterministic case-world tools.
    pub fn new(names: &[String], state: Arc<ToolState>) -> Self {
        Self {
            state,
            names: names.iter().cloned().collect(),
        }
    }

    /// Shared world state handle.
    pub fn state(&self) -> &Arc<ToolState> {
        &self.state
    }
}

impl ToolSource for WorldToolSource {
    fn specs(&self, ctx: &TaskContext) -> Vec<ToolSpec> {
        if ctx.is_internal() {
            return Vec::new();
        }
        self.names
            .iter()
            .filter(|name| ctx.tool_policy.allows(&ToolName::new((*name).clone())))
            .map(|name| {
                let (schema, description) = tool_definition(name);
                ToolSpec::new(name.clone(), json_to_domain(&schema))
                    .with_description(description)
                    .with_waitability(Waitability::NonWaitable)
            })
            .collect()
    }

    fn start(&self, call: ToolCallRequest, ctx: &TaskContext) -> Result<ToolExecution, ToolError> {
        if ctx.is_internal() || !ctx.tool_policy.allows(&call.tool_name) {
            return Err(
                ToolError::new(format!("tool {} is not allowed", call.tool_name))
                    .with_code("tool_not_allowed"),
            );
        }
        let input = domain_to_json(&call.input);
        self.state
            .invoke(call.tool_name.as_str(), &input, ctx.thread_id.as_str())
    }
}

/// Tool source wrapper enforcing a case's declared `tools` whitelist on
/// benchmark main threads while leaving internal memory task tools governed
/// by their own `ToolPolicy` (INV-KER-4).
pub(crate) struct CaseToolWhitelist {
    inner: Arc<dyn ToolSource>,
    allowed: BTreeSet<String>,
}

impl CaseToolWhitelist {
    /// Wrap `inner` so non-internal threads only see `allowed` tools.
    pub(crate) fn new(
        inner: Arc<dyn ToolSource>,
        allowed: impl IntoIterator<Item = String>,
    ) -> Self {
        Self {
            inner,
            allowed: allowed.into_iter().collect(),
        }
    }
}

impl ToolSource for CaseToolWhitelist {
    fn specs(&self, ctx: &TaskContext) -> Vec<ToolSpec> {
        let specs = self.inner.specs(ctx);
        if ctx.is_internal() {
            return specs;
        }
        specs
            .into_iter()
            .filter(|spec| self.allowed.contains(spec.name.as_str()))
            .collect()
    }

    fn start(&self, call: ToolCallRequest, ctx: &TaskContext) -> Result<ToolExecution, ToolError> {
        if !ctx.is_internal() && !self.allowed.contains(call.tool_name.as_str()) {
            return Err(ToolError::new(format!(
                "tool {} is not declared by case tools",
                call.tool_name
            ))
            .with_code("tool_not_allowed"));
        }
        self.inner.start(call, ctx)
    }
}

/// Counting proxy for internal memory tools so their usage stays separate
/// from the eval tool-call budget and report list.
pub struct CountingToolSource {
    inner: Arc<dyn ToolSource>,
    counter: Arc<std::sync::atomic::AtomicU64>,
}

impl CountingToolSource {
    /// Wrap one tool source with an internal-call counter.
    pub fn new(inner: Arc<dyn ToolSource>, counter: Arc<std::sync::atomic::AtomicU64>) -> Self {
        Self { inner, counter }
    }
}

impl ToolSource for CountingToolSource {
    fn specs(&self, ctx: &TaskContext) -> Vec<ToolSpec> {
        self.inner.specs(ctx)
    }

    fn start(&self, call: ToolCallRequest, ctx: &TaskContext) -> Result<ToolExecution, ToolError> {
        if ctx.is_internal() {
            self.counter
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        self.inner.start(call, ctx)
    }
}

/// Schema and neutral description for one case-world tool.
pub fn tool_definition(name: &str) -> (Value, String) {
    let schema = match name {
        "calendar.list_events" => json!({
            "type": "object",
            "properties": {
                "date": {
                    "type": "string",
                    "description": "Single date in YYYY-MM-DD format (for example \"2026-03-01\"); events whose start begins with this date are listed."
                },
                "start_date": {
                    "type": "string",
                    "description": "Inclusive range start date in YYYY-MM-DD format; combined with end_date (or alone for an open-ended range) lists events across a date range."
                },
                "end_date": {
                    "type": "string",
                    "description": "Inclusive range end date in YYYY-MM-DD format; combined with start_date lists events across a date range."
                }
            }
        }),
        "calendar.create_event" => json!({
            "type": "object",
            "properties": {
                "title": {"type": "string"},
                "start": {"type": "string"},
                "end": {"type": "string"},
                "attendees": {"type": "array", "items": {"type": "string"}}
            },
            "required": ["title", "start", "end"]
        }),
        "contacts.lookup" => json!({
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "Name, relation, phone, or email keywords separated by spaces; all keywords must match. Empty query lists all contacts."
                }
            },
            "required": ["query"]
        }),
        "email.search" => json!({
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "Subject, sender, recipient, or body keywords separated by spaces; all keywords must match. Empty query lists all emails."
                }
            },
            "required": ["query"]
        }),
        "email.send" => json!({
            "type": "object",
            "properties": {
                "to": {"type": "string"},
                "subject": {"type": "string"},
                "body": {"type": "string"}
            },
            "required": ["to", "subject", "body"]
        }),
        "weather.get" => json!({
            "type": "object",
            "properties": {
                "city": {
                    "type": "string",
                    "description": "City name exactly as stored in the world, for example \"杭州\"."
                },
                "date": {
                    "type": "string",
                    "description": "Date in YYYY-MM-DD format, for example \"2026-03-01\"."
                }
            },
            "required": ["city", "date"]
        }),
        "notes.read" => json!({
            "type": "object",
            "properties": {
                "path": {
                    "type": "string",
                    "description": "Relative note path without a leading slash, with or without a leading \"notes/\" prefix, for example \"docs/modules.md\" or \"项目进展.md\"; a leading \"notes/\" prefix is normalized."
                }
            },
            "required": ["path"]
        }),
        "notes.write" => json!({
            "type": "object",
            "properties": {
                "path": {
                    "type": "string",
                    "description": "Relative note path without a leading slash, with or without a leading \"notes/\" prefix, for example \"notes/team.md\" or \"项目进展_0118.md\"; the path is normalized and the final written path is returned."
                },
                "content": {"type": "string"}
            },
            "required": ["path", "content"]
        }),
        "restaurant.search" => json!({
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "Restaurant name, cuisine, tag, or notes keywords separated by spaces; any keyword may match. Empty query lists available restaurants."
                },
                "tags": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional tag keywords; any tag may match."
                }
            },
            "required": ["query"]
        }),
        "restaurant.order" => json!({
            "type": "object",
            "properties": {
                "restaurant": {"type": "string"},
                "items": {},
                "note": {"type": "string"}
            },
            "required": ["restaurant", "items"]
        }),
        "travel.search_flights" => json!({
            "type": "object",
            "properties": {
                "from": {
                    "type": "string",
                    "description": "Departure city name; exact match when provided."
                },
                "to": {
                    "type": "string",
                    "description": "Arrival city name; exact match when provided."
                },
                "date": {
                    "type": "string",
                    "description": "Date in YYYY-MM-DD format; exact match when provided."
                }
            }
        }),
        "travel.book_flight" => json!({
            "type": "object",
            "properties": {
                "flight_id": {"type": "string"},
                "passenger": {"type": "string"}
            },
            "required": ["flight_id", "passenger"]
        }),
        "orders.get" => json!({
            "type": "object",
            "properties": {"id": {"type": "string"}},
            "required": ["id"]
        }),
        "orders.refund" => json!({
            "type": "object",
            "properties": {
                "order_id": {"type": "string"},
                "reason": {"type": "string"}
            },
            "required": ["order_id"]
        }),
        _ => json!({"type": "object", "additionalProperties": true}),
    };
    let description = match name {
        "notes.read" => "Notes tool notes.read: read a note by relative path without a leading slash; a leading \"notes/\" prefix is accepted and normalized (for example \"docs/modules.md\" or \"notes/team.md\"). If the path is not found, returns available note paths without their contents; when no notes exist, says that no notes are available.".to_owned(),
        "notes.write" => "Notes tool notes.write: write a note at a relative path without a leading slash (for example \"notes/team.md\" or \"项目进展_0118.md\"). A leading \"notes/\" prefix is accepted and normalized so duplicate prefixes are not added; a literal \"notes\" prefix or empty path falls back to \"untitled.md\". Returns the final written path as notes/<path>.".to_owned(),
        "email.search" => "Email tool email.search: search by subject, sender, recipient, or body keywords separated by spaces (all keywords must match; an empty query lists all emails). If nothing matches, returns available email metadata and search tips.".to_owned(),
        "contacts.lookup" => "Contacts tool contacts.lookup: look up contacts by name, relation, phone, or email keywords separated by spaces (all keywords must match; an empty query lists all contacts). If nothing matches, returns available contacts and search tips.".to_owned(),
        "restaurant.search" => "Restaurant tool restaurant.search: search by restaurant name, cuisine, tags, or notes keywords separated by spaces (any keyword may match; an empty query lists available restaurants) and optionally filter by tags (any tag may match). Returns up to 8 matching restaurants. If nothing matches, returns available restaurants with name, cuisine, and tags (without notes) and search tips.".to_owned(),
        "travel.search_flights" => "Travel tool travel.search_flights: search flights by exact from/to city names and YYYY-MM-DD date. If nothing matches, returns field and format guidance without listing flight data.".to_owned(),
        "calendar.list_events" => "Calendar tool calendar.list_events: list events for a single YYYY-MM-DD date (date) or across an inclusive start_date/end_date range. If no events match, returns a field and format hint without listing other events.".to_owned(),
        "weather.get" => "Weather tool weather.get: lookup city weather for a YYYY-MM-DD date. If no data matches, returns a field and format hint without listing other cities or dates.".to_owned(),
        _ => format!("Tool {name}"),
    };
    (schema, description)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_descriptions_stay_neutral() {
        for name in [
            "notes.read",
            "notes.write",
            "email.search",
            "contacts.lookup",
            "restaurant.search",
            "travel.search_flights",
            "calendar.list_events",
            "weather.get",
        ] {
            let (schema, description) = tool_definition(name);
            assert_eq!(schema["type"], "object", "{name}");
            for meta in [
                "Deterministic",
                "benchmark",
                "fake",
                "memory",
                "ask the user",
                "guess",
            ] {
                assert!(
                    !description.contains(meta),
                    "{name} description must stay neutral, found {meta:?}: {description}"
                );
            }
        }
        let (_, restaurant) = tool_definition("restaurant.search");
        assert!(!restaurant.contains("all matching"));
        assert!(!restaurant.contains("全部匹配"));
        assert!(!restaurant.contains("will not return more"));
        let (_, notes) = tool_definition("notes.read");
        assert!(notes.contains("without their contents"));
    }

    #[test]
    fn eval_tool_calls_over_cap_are_rejected_without_side_effect() {
        let state = ToolState::new(World::default());
        state.set_phase(ToolPhase::Eval);
        state.begin_eval_tool_call_limit_for_test(1);
        let first = state
            .invoke(
                "notes.write",
                &json!({"path":"one.md","content":"1"}),
                "thr_1",
            )
            .expect("first");
        assert!(first.content.contains("one.md"));
        let second = state.invoke(
            "notes.write",
            &json!({"path":"two.md","content":"2"}),
            "thr_1",
        );
        let error = second.expect_err("second rejected");
        assert_eq!(error.agos_code.as_deref(), Some("max_tool_calls_exceeded"));
        assert!(error.message.contains("max_tool_calls_exceeded"));
        let world = state.world_snapshot();
        assert_eq!(world["notes"]["one.md"], "1");
        assert!(world["notes"].get("two.md").is_none());
        assert_eq!(state.calls().len(), 1);
        assert_eq!(state.eval_tool_calls_executed(), 1);
        assert_eq!(state.eval_tool_call_limit_exceeded(), Some(1));
    }

    #[test]
    fn recorded_result_takes_priority_but_world_still_mutates() {
        let state = ToolState::new(World::default());
        state.set_phase(ToolPhase::WriteReplay);
        let trace: Trace = serde_json::from_value(json!({
            "id": "W1",
            "role": "write",
            "bot": "bot_a",
            "thread": "w",
            "steps": [
                {"role":"user","text":"write"},
                {"role":"assistant","tool_calls":[{"id":"c1","name":"notes.write","arguments":{"path":"notes/team.md","content":"from trace"}}]},
                {"role":"tool","call_id":"c1","name":"notes.write","result":"recorded write result"}
            ]
        }))
        .expect("trace");
        state.load_recorded(&trace, ToolPhase::WriteReplay);
        let result = state
            .invoke(
                "notes.write",
                &json!({"path":"notes/team.md","content":"from trace"}),
                "thr_1",
            )
            .expect("ok");
        assert_eq!(result.content, "recorded write result");
        let world = state.world_snapshot();
        assert_eq!(world["notes"]["team.md"], "from trace");
        assert!(world["notes"].get("notes/team.md").is_none());
        let calls = state.calls();
        assert_eq!(calls.len(), 1);
        assert!(calls[0].replayed);
    }

    #[test]
    fn internal_memory_tasks_cannot_see_or_call_world_tools() {
        // INV-KER-4: specs and dispatch apply the same policy filtering so
        // internal memory tasks cannot see or invoke world tools.
        use agos_domain::{BotId, TaskTag, ThreadId};
        use agos_thread::{
            Durability, Ownership, ProjectionScope, TaskBudgets, TaskContext, ToolPolicy,
        };
        let state = Arc::new(ToolState::new(World::default()));
        let source = WorldToolSource::new(
            &["notes.read".to_owned(), "notes.write".to_owned()],
            Arc::clone(&state),
        );
        let bot_id = BotId::parse("bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5a").expect("bot");
        let thread_id =
            ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").expect("thread");
        let internal = TaskContext {
            bot_id: bot_id.clone(),
            thread_id: thread_id.clone(),
            base_priority: 128,
            durability: Durability::Ephemeral,
            ownership: Ownership::BotRootDetached,
            tool_policy: ToolPolicy::Allow(BTreeSet::from([ToolName::new("memory_list")])),
            model_projection: ProjectionScope::Full,
            task_tag: Some(TaskTag::new("internal/collect")),
            budgets: TaskBudgets::default(),
            origin: agos_domain::ThreadOrigin::Automated,
        };
        assert!(source.specs(&internal).is_empty());
        let call = ToolCallRequest {
            call_id: agos_domain::ToolCallId::parse("call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c")
                .expect("call"),
            turn_id: agos_domain::TurnId::parse("turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d")
                .expect("turn"),
            reply_message_id: agos_domain::MessageId::parse(
                "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e",
            )
            .expect("msg"),
            provider_call_id: None,
            tool_name: ToolName::new("notes.write"),
            input: json_to_domain(&json!({"path":"n.md","content":"x"})),
            idempotency_key: "k".to_owned(),
            attempt: 1,
        };
        assert!(source.start(call, &internal).is_err());
        assert!(state.world_snapshot()["notes"].get("n.md").is_none());

        let public = TaskContext {
            durability: Durability::Durable,
            ownership: Ownership::BotRootDetached,
            tool_policy: ToolPolicy::All,
            task_tag: None,
            origin: agos_domain::ThreadOrigin::User,
            ..internal
        };
        assert_eq!(source.specs(&public).len(), 2);
    }

    impl ToolState {
        fn begin_eval_tool_call_limit_for_test(&self, limit: usize) {
            self.begin_eval_tool_call_cap(limit);
        }
    }
}
