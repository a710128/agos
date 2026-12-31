//! Deterministic world tool runtime with scripted-replay result overrides.
//!
//! Spec: docs/architecture/repository.md, docs/architecture/tools.md

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};

use agos_domain::{ErrorInfo, ThreadId};
use agos_thread::{ToolSpec, ToolWaitability};
use agos_tools::{
    FreshIdempotencyGuard, ToolInvocation, ToolInvocationResult, ToolInvoker, ToolRegistry,
    ToolRuntime, canonical_json,
};
use serde::Serialize;
use serde_json::{Value, json};

use crate::case::Trace;
use crate::world::World;

/// Tool execution phase recorded in reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolPhase {
    /// Write trace replay.
    WriteReplay,
    /// Read trace pre-step replay.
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
    /// Replay/eval phase label.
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

struct ReplayState {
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
    replay: Mutex<ReplayState>,
    log: Mutex<Vec<ToolCallLog>>,
    eval_calls: Mutex<EvalToolCallState>,
}

impl ToolState {
    /// Construct fresh state from a case's initial world.
    pub fn new(world: World) -> Self {
        Self {
            world: Mutex::new(world),
            replay: Mutex::new(ReplayState {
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
    ///
    /// Parallel tool calls within one step can finish in any order; sorting by
    /// phase then call identity keeps reports identical across runs and
    /// `--jobs` values.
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

    /// Load recorded tool results for one trace and enable replay overrides.
    pub fn load_replay(&self, trace: &Trace, phase: ToolPhase) {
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
        let mut replay = self.replay.lock().unwrap_or_else(PoisonError::into_inner);
        replay.active = true;
        replay.phase = phase;
        replay.results = results;
    }

    /// Switch to the given phase without replay overrides.
    pub fn set_phase(&self, phase: ToolPhase) {
        let mut replay = self.replay.lock().unwrap_or_else(PoisonError::into_inner);
        replay.active = false;
        replay.phase = phase;
        replay.results.clear();
    }

    /// Disable replay overrides.
    pub fn clear_replay(&self) {
        let mut replay = self.replay.lock().unwrap_or_else(PoisonError::into_inner);
        replay.active = false;
        replay.results.clear();
    }
}

struct WorldToolInvoker {
    state: Arc<ToolState>,
}

impl ToolInvoker for WorldToolInvoker {
    fn invoke(&self, invocation: &ToolInvocation) -> ToolInvocationResult {
        let key = (
            invocation.tool_name.clone(),
            canonical_json(&invocation.input),
        );
        let (phase, recorded) = {
            let mut replay = self
                .state
                .replay
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let recorded = if replay.active {
                replay.results.get_mut(&key).and_then(VecDeque::pop_front)
            } else {
                None
            };
            (replay.phase, recorded)
        };
        if phase == ToolPhase::Eval {
            let rejected_limit = {
                let mut eval = self
                    .state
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
                return ToolInvocationResult::tool_error(
                    ErrorInfo::non_retryable("max_tool_calls_exceeded", message.clone()),
                    message,
                );
            }
        }
        let world_result = {
            let mut world = self
                .state
                .world
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            world.execute(&invocation.tool_name, &invocation.input)
        };
        let (content, replayed) = match recorded {
            Some(recorded) => (recorded, true),
            None => match world_result {
                Ok(content) => (content, false),
                Err(message) => {
                    self.state
                        .log
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push(ToolCallLog {
                            phase: phase.as_str().to_owned(),
                            thread_id: invocation.thread_id.to_string(),
                            name: invocation.tool_name.clone(),
                            input: invocation.input.clone(),
                            result: clip(&message),
                            replayed: false,
                        });
                    return ToolInvocationResult::tool_error(
                        ErrorInfo::non_retryable("unknown_tool", message.clone()),
                        message,
                    );
                }
            },
        };
        self.state
            .log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(ToolCallLog {
                phase: phase.as_str().to_owned(),
                thread_id: invocation.thread_id.to_string(),
                name: invocation.tool_name.clone(),
                input: invocation.input.clone(),
                result: clip(&content),
                replayed,
            });
        ToolInvocationResult::ok(Value::String(content.clone()), content)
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

/// Construct a ToolRuntime exposing the deterministic world tools.
pub fn build_tool_runtime(names: &[String], state: Arc<ToolState>) -> ToolRuntime {
    let unique: BTreeSet<&str> = names.iter().map(String::as_str).collect();
    let mut registry = ToolRegistry::new();
    for name in unique {
        let (schema, description) = tool_definition(name);
        let spec =
            ToolSpec::new(name, schema, ToolWaitability::NonWaitable).with_description(description);
        registry.register_invoker(
            spec,
            Arc::new(WorldToolInvoker {
                state: Arc::clone(&state),
            }),
        );
    }
    ToolRuntime::new(registry, Arc::new(FreshIdempotencyGuard))
}

/// Thread id helper used by log assertions.
pub fn thread_id_string(thread_id: &ThreadId) -> String {
    thread_id.to_string()
}

fn tool_definition(name: &str) -> (Value, String) {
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
    fn tool_definitions_describe_path_formats_and_empty_result_guidance() {
        let (notes_schema, notes_description) = tool_definition("notes.read");
        assert!(
            notes_description.contains("relative path without a leading slash"),
            "{notes_description}"
        );
        assert!(notes_description.contains("docs/modules.md"));
        assert!(notes_description.contains("returns available note paths without their contents"));
        assert!(
            notes_description.contains("\"notes/\" prefix is accepted and normalized"),
            "{notes_description}"
        );
        for meta in [
            "Deterministic",
            "benchmark",
            "fake",
            "memory",
            "ask the user",
            "guess",
            "enumerat",
        ] {
            assert!(
                !notes_description.contains(meta),
                "notes.read description must stay neutral, found {meta:?}: {notes_description}"
            );
        }
        assert!(
            notes_schema["properties"]["path"]["description"]
                .as_str()
                .expect("path description")
                .contains("docs/modules.md")
        );
        assert!(
            notes_schema["properties"]["path"]["description"]
                .as_str()
                .expect("path description")
                .contains("\"notes/\" prefix is normalized")
        );
        assert_eq!(notes_schema["required"], json!(["path"]));

        let (write_schema, write_description) = tool_definition("notes.write");
        assert!(write_description.contains("relative path"));
        assert!(write_description.contains("notes/team.md"));
        assert!(
            write_description.contains("\"notes/\" prefix is accepted and normalized"),
            "{write_description}"
        );
        assert!(
            write_description.contains("Returns the final written path"),
            "{write_description}"
        );
        assert!(
            write_description.contains("falls back to \"untitled.md\""),
            "{write_description}"
        );
        assert!(
            write_schema["properties"]["path"]["description"]
                .as_str()
                .expect("write path description")
                .contains("notes/team.md")
        );
        assert!(
            write_schema["properties"]["path"]["description"]
                .as_str()
                .expect("write path description")
                .contains("final written path is returned")
        );

        let (email_schema, email_description) = tool_definition("email.search");
        assert!(email_description.contains("empty query lists all emails"));
        assert!(email_description.contains("available email metadata"));
        assert!(
            email_schema["properties"]["query"]["description"]
                .as_str()
                .expect("email query description")
                .contains("all keywords must match")
        );

        let (contacts_schema, contacts_description) = tool_definition("contacts.lookup");
        assert!(contacts_description.contains("empty query lists all contacts"));
        assert!(contacts_description.contains("available contacts"));
        assert!(
            contacts_schema["properties"]["query"]["description"]
                .as_str()
                .expect("contacts query description")
                .contains("all keywords must match")
        );

        let (restaurant_schema, restaurant_description) = tool_definition("restaurant.search");
        assert!(restaurant_description.contains("any keyword may match"));
        assert!(restaurant_description.contains("empty query lists available restaurants"));
        assert!(restaurant_description.contains("without notes"));
        assert!(restaurant_description.contains("search tips"));
        assert!(restaurant_description.contains("up to 8 matching restaurants"));
        for overpromise in [
            "all matching",
            "全部匹配",
            "will not return more",
            "same query need not",
            "other criteria",
            "Deterministic",
            "benchmark",
            "memory",
        ] {
            assert!(
                !restaurant_description.contains(overpromise),
                "restaurant.search description must stay factual, found {overpromise:?}: {restaurant_description}"
            );
        }
        assert!(
            restaurant_schema["properties"]["query"]["description"]
                .as_str()
                .expect("restaurant query description")
                .contains("any keyword may match")
        );
        assert!(
            restaurant_schema["properties"]["tags"]["description"]
                .as_str()
                .expect("restaurant tags description")
                .contains("any tag may match")
        );
        assert_eq!(restaurant_schema["required"], json!(["query"]));

        let (travel_schema, travel_description) = tool_definition("travel.search_flights");
        assert!(travel_description.contains("exact from/to city names"));
        assert!(travel_description.contains("YYYY-MM-DD"));
        assert!(travel_description.contains("without listing flight data"));
        for meta in [
            "enumerat",
            "memory",
            "Deterministic",
            "benchmark",
            "ask the user",
        ] {
            assert!(
                !travel_description.contains(meta),
                "travel.search_flights description must stay factual, found {meta:?}: {travel_description}"
            );
        }
        assert!(
            travel_schema["properties"]["from"]["description"]
                .as_str()
                .expect("flight from description")
                .contains("exact match")
        );
        assert!(
            travel_schema["properties"]["date"]["description"]
                .as_str()
                .expect("flight date description")
                .contains("YYYY-MM-DD")
        );

        let (calendar_schema, calendar_description) = tool_definition("calendar.list_events");
        assert!(calendar_description.contains("YYYY-MM-DD"));
        assert!(calendar_description.contains("without listing other events"));
        assert!(
            calendar_description.contains("start_date/end_date range"),
            "{calendar_description}"
        );
        for meta in [
            "enumerat",
            "prefer",
            "memory",
            "Deterministic",
            "benchmark",
            "ask the user",
        ] {
            assert!(
                !calendar_description.contains(meta),
                "calendar description must stay factual, found {meta:?}: {calendar_description}"
            );
        }
        assert!(
            calendar_schema["properties"]["date"]["description"]
                .as_str()
                .expect("calendar date description")
                .contains("YYYY-MM-DD")
        );
        assert!(
            calendar_schema["properties"]["start_date"]["description"]
                .as_str()
                .expect("calendar start_date description")
                .contains("YYYY-MM-DD")
        );
        assert!(
            calendar_schema["properties"]["start_date"]["description"]
                .as_str()
                .expect("calendar start_date description")
                .contains("YYYY-MM-DD")
        );
        assert!(
            calendar_schema["properties"]["end_date"]["description"]
                .as_str()
                .expect("calendar end_date description")
                .contains("YYYY-MM-DD")
        );
        assert!(
            calendar_schema.get("required").is_none(),
            "single date or range dates are both accepted: {calendar_schema}"
        );

        let (weather_schema, weather_description) = tool_definition("weather.get");
        assert!(weather_description.contains("YYYY-MM-DD"));
        assert!(weather_description.contains("without listing other cities or dates"));
        for meta in [
            "enumerat",
            "memory",
            "Deterministic",
            "benchmark",
            "ask the user",
        ] {
            assert!(
                !weather_description.contains(meta),
                "weather.get description must stay factual, found {meta:?}: {weather_description}"
            );
        }
        assert!(
            weather_schema["properties"]["city"]["description"]
                .as_str()
                .expect("weather city description")
                .contains("City name")
        );
        assert!(
            weather_schema["properties"]["date"]["description"]
                .as_str()
                .expect("weather date description")
                .contains("YYYY-MM-DD")
        );
        assert_eq!(weather_schema["required"], json!(["city", "date"]));

        let (_, other_description) = tool_definition("orders.get");
        assert_eq!(other_description, "Tool orders.get");

        for name in [
            "calendar.list_events",
            "calendar.create_event",
            "contacts.lookup",
            "email.search",
            "email.send",
            "weather.get",
            "notes.read",
            "notes.write",
            "restaurant.search",
            "restaurant.order",
            "travel.search_flights",
            "travel.book_flight",
            "orders.get",
            "orders.refund",
        ] {
            let (_, description) = tool_definition(name);
            for forbidden in [
                "Deterministic",
                "fake",
                "benchmark",
                "memory",
                "ask the user",
            ] {
                assert!(
                    !description.contains(forbidden),
                    "{name} description must not contain {forbidden:?}: {description}"
                );
            }
        }
    }
}
