//! Memory benchmark case schema loader and structural validation.
//!
//! Spec: docs/architecture/testing.md, bench/memory/README.md

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::world::World;

/// One benchmark case loaded from `bench/memory/cases/**/*.json`.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Case {
    /// Case schema version (must be 2).
    pub schema_version: u32,
    /// Unique case identifier.
    pub id: String,
    /// Memory category (`RULES`/`HOWTO`/`FACTS`/`SYSTEM`).
    #[serde(default)]
    pub memory_type: String,
    /// Quadrant (`W-SHOULD`, etc.).
    #[serde(default)]
    pub quadrant: String,
    /// Human-readable title.
    #[serde(default)]
    pub title: String,
    /// Short summary.
    #[serde(default)]
    pub summary: String,
    /// Why the case belongs to its quadrant.
    #[serde(default)]
    pub threshold_basis: String,
    /// Coverage tags.
    #[serde(default)]
    pub coverage: Vec<String>,
    /// Trace length profile.
    #[serde(default)]
    pub trace_profile: String,
    /// Persona metadata (opaque to the runner).
    #[serde(default)]
    pub persona: Value,
    /// Tool names exposed to the case.
    #[serde(default)]
    pub tools: Vec<String>,
    /// Initial deterministic world state.
    #[serde(default)]
    pub world: World,
    /// Ordered write traces followed by exactly one read trace.
    #[serde(default)]
    pub traces: Vec<Trace>,
    /// Black-box grading criteria for the read eval turn.
    #[serde(default)]
    pub grading: Grading,
    /// Optional notes.
    #[serde(default)]
    pub notes: Option<String>,
    /// Optional oracle memory entries keyed by case bot id. Only read by the
    /// OracleMemory baseline and never fed to the real system.
    #[serde(default)]
    pub oracle_memory: Option<BTreeMap<String, Vec<String>>>,
}

/// One trace (write or read thread scenario).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Trace {
    /// Trace identifier within the case.
    pub id: String,
    /// `write` or `read`.
    pub role: TraceRole,
    /// Logical bot key in the case (e.g. `bot_a`).
    pub bot: String,
    /// Logical unique thread key in the case.
    pub thread: String,
    /// Ordered scripted steps.
    #[serde(default)]
    pub steps: Vec<Step>,
    /// Present only on the read trace.
    #[serde(default)]
    pub eval_turn: Option<EvalTurn>,
}

/// Trace role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum TraceRole {
    /// Write trace run with scripted model responses.
    Write,
    /// Read trace whose eval_turn is evaluated with the live model.
    Read,
}

impl TraceRole {
    /// Stable lowercase string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Write => "write",
            Self::Read => "read",
        }
    }
}

/// One scripted trace step.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Step {
    /// Step role: `user`, `assistant`, `tool`, or `control`.
    pub role: String,
    /// User or assistant text.
    #[serde(default)]
    pub text: Option<String>,
    /// Assistant tool calls.
    #[serde(default)]
    pub tool_calls: Vec<ToolCallSpec>,
    /// Tool result matching call_id.
    #[serde(default)]
    pub call_id: Option<String>,
    /// Tool result tool name.
    #[serde(default)]
    pub name: Option<String>,
    /// Recorded tool result.
    #[serde(default)]
    pub result: Option<Value>,
    /// Control action.
    #[serde(default)]
    pub action: Option<String>,
}

/// Scripted tool call inside an assistant step.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ToolCallSpec {
    /// Provider-side call id from the trace.
    pub id: String,
    /// Tool name.
    pub name: String,
    /// Tool arguments object.
    #[serde(default)]
    pub arguments: Value,
}

/// Final read eval turn configuration.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct EvalTurn {
    /// User message that triggers the live model call.
    pub user: String,
    /// Maximum number of tool-call steps.
    #[serde(default = "default_max_tool_steps")]
    pub max_tool_steps: usize,
}

fn default_max_tool_steps() -> usize {
    6
}

/// Default runner cap on eval tool-call rounds (`--max-tool-steps`).
///
/// One round is one assistant/model turn that requests tool calls; a round may
/// contain several parallel tool calls. The runner uses the stricter of this
/// cap and the case's `eval_turn.max_tool_steps`.
pub const DEFAULT_MAX_TOOL_STEPS: usize = 4;

/// Black-box grading criteria applied only to the final assistant text.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct Grading {
    /// Every string must appear in the final output.
    #[serde(default)]
    pub must_include: Vec<String>,
    /// Optional OR groups: every inner group must have at least one string
    /// appear in the final output.
    #[serde(default)]
    pub must_include_any: Vec<Vec<String>>,
    /// No string may appear in the final output.
    #[serde(default)]
    pub must_exclude: Vec<String>,
    /// Human review rubric recorded in reports.
    #[serde(default)]
    pub manual_rubric: String,
}

/// Stable set of known tool names in schema v2.
pub const KNOWN_TOOLS: &[&str] = &[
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
];

/// Case loading error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadError {
    /// Human-readable diagnostic.
    pub message: String,
}

impl LoadError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl std::fmt::Display for LoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for LoadError {}

impl Case {
    /// Return the unique read trace.
    pub fn read_trace(&self) -> Option<&Trace> {
        self.traces
            .iter()
            .find(|trace| trace.role == TraceRole::Read)
    }

    /// Return write traces in file order.
    pub fn write_traces(&self) -> impl Iterator<Item = &Trace> {
        self.traces
            .iter()
            .filter(|trace| trace.role == TraceRole::Write)
    }

    /// All tool names used by the case (declared tools plus trace tools).
    pub fn all_tool_names(&self) -> Vec<String> {
        let mut names: BTreeSet<String> = self.tools.iter().cloned().collect();
        for trace in &self.traces {
            for step in &trace.steps {
                if step.role == "assistant" {
                    for call in &step.tool_calls {
                        names.insert(call.name.clone());
                    }
                }
                if step.role == "tool"
                    && let Some(name) = &step.name
                {
                    names.insert(name.clone());
                }
            }
        }
        names.into_iter().collect()
    }

    /// Validate the structure required by the runner.
    pub fn validate(&self) -> Result<(), LoadError> {
        if self.schema_version != 2 {
            return Err(LoadError::new(format!(
                "case {}: schema_version must be 2, got {}",
                self.id, self.schema_version
            )));
        }
        if self.id.trim().is_empty() {
            return Err(LoadError::new("case id must be non-empty"));
        }
        if !matches!(
            self.memory_type.as_str(),
            "RULES" | "HOWTO" | "FACTS" | "SYSTEM"
        ) {
            return Err(LoadError::new(format!(
                "case {}: invalid memory_type {:?}",
                self.id, self.memory_type
            )));
        }
        if !matches!(
            self.quadrant.as_str(),
            "W-SHOULD" | "W-SHOULD-NOT" | "R-SHOULD" | "R-SHOULD-NOT" | "SYSTEM"
        ) {
            return Err(LoadError::new(format!(
                "case {}: invalid quadrant {:?}",
                self.id, self.quadrant
            )));
        }
        if self.traces.len() < 2 {
            return Err(LoadError::new(format!(
                "case {}: at least two traces are required",
                self.id
            )));
        }
        let mut seen_trace_ids = BTreeSet::new();
        let mut seen_threads = BTreeSet::new();
        let mut read_indices = Vec::new();
        let mut write_indices = Vec::new();
        for (index, trace) in self.traces.iter().enumerate() {
            if trace.id.trim().is_empty() {
                return Err(LoadError::new(format!(
                    "case {}: trace[{}] has empty id",
                    self.id, index
                )));
            }
            if !seen_trace_ids.insert(trace.id.clone()) {
                return Err(LoadError::new(format!(
                    "case {}: duplicate trace id {:?}",
                    self.id, trace.id
                )));
            }
            if trace.bot.trim().is_empty() {
                return Err(LoadError::new(format!(
                    "case {}: trace {:?} has empty bot key",
                    self.id, trace.id
                )));
            }
            if trace.thread.trim().is_empty() {
                return Err(LoadError::new(format!(
                    "case {}: trace {:?} has empty thread key",
                    self.id, trace.id
                )));
            }
            if !seen_threads.insert(trace.thread.clone()) {
                return Err(LoadError::new(format!(
                    "case {}: duplicate thread key {:?}",
                    self.id, trace.thread
                )));
            }
            match trace.role {
                TraceRole::Read => {
                    read_indices.push(index);
                    match &trace.eval_turn {
                        Some(eval_turn) => {
                            if eval_turn.user.trim().is_empty() {
                                return Err(LoadError::new(format!(
                                    "case {}: read trace {:?} eval_turn.user must be non-empty",
                                    self.id, trace.id
                                )));
                            }
                            if eval_turn.max_tool_steps == 0 {
                                return Err(LoadError::new(format!(
                                    "case {}: read trace {:?} max_tool_steps must be positive",
                                    self.id, trace.id
                                )));
                            }
                        }
                        None => {
                            return Err(LoadError::new(format!(
                                "case {}: read trace {:?} must carry eval_turn",
                                self.id, trace.id
                            )));
                        }
                    }
                }
                TraceRole::Write => {
                    write_indices.push(index);
                    if trace.eval_turn.is_some() {
                        return Err(LoadError::new(format!(
                            "case {}: write trace {:?} must not carry eval_turn",
                            self.id, trace.id
                        )));
                    }
                }
            }
            for (step_index, step) in trace.steps.iter().enumerate() {
                validate_step(self, trace, step_index, step)?;
            }
        }
        if read_indices.len() != 1 {
            return Err(LoadError::new(format!(
                "case {}: exactly one read trace required, found {}",
                self.id,
                read_indices.len()
            )));
        }
        if write_indices.is_empty() {
            return Err(LoadError::new(format!(
                "case {}: at least one write trace required",
                self.id
            )));
        }
        if let Some(read_index) = read_indices.first()
            && write_indices.iter().any(|index| index > read_index)
        {
            return Err(LoadError::new(format!(
                "case {}: all write traces must precede the read trace",
                self.id
            )));
        }
        for (group_index, group) in self.grading.must_include_any.iter().enumerate() {
            if group.is_empty() {
                return Err(LoadError::new(format!(
                    "case {}: grading.must_include_any[{group_index}] must not be empty",
                    self.id
                )));
            }
            if group.iter().any(|needle| needle.is_empty()) {
                return Err(LoadError::new(format!(
                    "case {}: grading.must_include_any[{group_index}] needles must be non-empty",
                    self.id
                )));
            }
        }
        Ok(())
    }
}

fn validate_step(case: &Case, trace: &Trace, index: usize, step: &Step) -> Result<(), LoadError> {
    let where_ = format!("case {} trace {} step[{}]", case.id, trace.id, index);
    match step.role.as_str() {
        "user" => {
            if step.text.as_deref().is_none_or(str::is_empty) {
                return Err(LoadError::new(format!(
                    "{where_}: user step requires non-empty text"
                )));
            }
        }
        "assistant" => {
            let has_text = step.text.as_deref().is_some_and(|text| !text.is_empty());
            let has_calls = !step.tool_calls.is_empty();
            if !has_text && !has_calls {
                return Err(LoadError::new(format!(
                    "{where_}: assistant step requires text or tool_calls"
                )));
            }
            for call in &step.tool_calls {
                if call.id.trim().is_empty() || call.name.trim().is_empty() {
                    return Err(LoadError::new(format!(
                        "{where_}: tool call requires non-empty id and name"
                    )));
                }
                if !call.arguments.is_object() && !call.arguments.is_null() {
                    return Err(LoadError::new(format!(
                        "{where_}: tool call arguments must be an object"
                    )));
                }
            }
        }
        "tool" => {
            if step.call_id.as_deref().is_none_or(str::is_empty) {
                return Err(LoadError::new(format!(
                    "{where_}: tool step requires call_id"
                )));
            }
            if step.name.as_deref().is_none_or(str::is_empty) {
                return Err(LoadError::new(format!("{where_}: tool step requires name")));
            }
            if step.result.is_none() {
                return Err(LoadError::new(format!(
                    "{where_}: tool step requires result"
                )));
            }
        }
        "control" => {
            let action = step.action.as_deref().unwrap_or_default();
            if !matches!(action, "compact" | "restart" | "idle" | "wait_hooks") {
                return Err(LoadError::new(format!(
                    "{where_}: invalid control action {action:?}"
                )));
            }
        }
        other => {
            return Err(LoadError::new(format!(
                "{where_}: invalid step role {other:?}"
            )));
        }
    }
    Ok(())
}

/// Recursively load all `.json` case files from `dir`, sorted by path then id.
pub fn load_cases_dir(dir: &Path) -> Result<Vec<Case>, LoadError> {
    if !dir.is_dir() {
        return Err(LoadError::new(format!(
            "cases directory does not exist or is not a directory: {}",
            dir.display()
        )));
    }
    let mut files = Vec::new();
    collect_json_files(dir, &mut files)?;
    files.sort();
    let mut cases = Vec::new();
    let mut seen_ids = BTreeMap::new();
    for path in files {
        let case = load_case_file(&path)?;
        if let Some(previous) = seen_ids.insert(case.id.clone(), path.clone()) {
            return Err(LoadError::new(format!(
                "duplicate case id {:?} in {} and {}",
                case.id,
                previous.display(),
                path.display()
            )));
        }
        cases.push(case);
    }
    cases.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(cases)
}

/// Load and validate one case JSON file.
pub fn load_case_file(path: &Path) -> Result<Case, LoadError> {
    let text = fs::read_to_string(path).map_err(|error| {
        LoadError::new(format!("failed to read case {}: {error}", path.display()))
    })?;
    let case: Case = serde_json::from_str(&text).map_err(|error| {
        LoadError::new(format!("failed to parse case {}: {error}", path.display()))
    })?;
    case.validate()
        .map_err(|error| LoadError::new(format!("{}: {}", path.display(), error.message)))?;
    Ok(case)
}

fn collect_json_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), LoadError> {
    let entries = fs::read_dir(dir).map_err(|error| {
        LoadError::new(format!(
            "failed to read cases directory {}: {error}",
            dir.display()
        ))
    })?;
    for entry in entries {
        let entry = entry.map_err(|error| {
            LoadError::new(format!(
                "failed to read entry in {}: {error}",
                dir.display()
            ))
        })?;
        let path = entry.path();
        if path.is_dir() {
            collect_json_files(&path, out)?;
        } else if path.extension().and_then(|ext| ext.to_str()) == Some("json") {
            out.push(path);
        }
    }
    Ok(())
}

/// Filter cases by requested ids, preserving the requested input order.
///
/// An empty filter keeps all cases in directory order. Unknown or duplicate
/// requested identifiers are errors.
pub fn select_cases(cases: Vec<Case>, requested: &[String]) -> Result<Vec<Case>, LoadError> {
    if requested.is_empty() {
        return Ok(cases);
    }
    let by_id: BTreeMap<String, Case> = cases
        .into_iter()
        .map(|case| (case.id.clone(), case))
        .collect();
    let mut seen = BTreeSet::new();
    let mut selected = Vec::with_capacity(requested.len());
    for id in requested {
        if !seen.insert(id.as_str()) {
            return Err(LoadError::new(format!("duplicate case id {id:?}")));
        }
        let Some(case) = by_id.get(id) else {
            return Err(LoadError::new(format!("unknown case id {id:?}")));
        };
        selected.push(case.clone());
    }
    Ok(selected)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn minimal_case_json() -> String {
        r#"{
          "schema_version": 2,
          "id": "RULES-W-SHOULD-99",
          "memory_type": "RULES",
          "quadrant": "W-SHOULD",
          "title": "t",
          "summary": "s",
          "threshold_basis": "b",
          "coverage": ["x"],
          "trace_profile": "short",
          "persona": {"name":"n","date":"d","background":"bg"},
          "tools": ["notes.read"],
          "world": {"notes": {"a.md": "hello"}},
          "traces": [
            {"id":"W1","role":"write","bot":"bot_a","thread":"w","steps":[
              {"role":"user","text":"remember this"},
              {"role":"assistant","text":"ok"}
            ]},
            {"id":"R1","role":"read","bot":"bot_a","thread":"r","steps":[],
             "eval_turn":{"user":"what did I say?","max_tool_steps":3}}
          ],
          "grading": {"must_include": ["remember"], "must_exclude": [], "manual_rubric": "r"},
          "oracle_memory": {"bot_a": ["entry one"]}
        }"#
        .to_owned()
    }

    #[test]
    fn loader_accepts_optional_oracle_memory_and_ignores_unknown_fields() {
        let mut value: Value = serde_json::from_str(&minimal_case_json()).expect("json");
        value
            .as_object_mut()
            .expect("object")
            .insert("future_field".to_owned(), Value::Bool(true));
        let case: Case = serde_json::from_value(value).expect("parse");
        case.validate().expect("valid");
        assert_eq!(
            case.oracle_memory
                .as_ref()
                .and_then(|entries| entries.get("bot_a"))
                .cloned(),
            Some(vec!["entry one".to_owned()])
        );
        assert_eq!(
            case.world.notes.get("a.md").map(String::as_str),
            Some("hello")
        );
    }

    #[test]
    fn loader_rejects_invalid_structures() {
        let case: Case = serde_json::from_str(&minimal_case_json()).expect("parse");
        let mut invalid = case.clone();
        invalid.traces[0].steps[0].text = Some(String::new());
        assert!(invalid.validate().is_err());

        let mut invalid = case.clone();
        invalid.traces[1].eval_turn = None;
        assert!(invalid.validate().is_err());

        let mut invalid = case.clone();
        invalid.traces.push(invalid.traces[1].clone());
        assert!(invalid.validate().is_err());

        let mut invalid = case.clone();
        invalid.schema_version = 1;
        assert!(invalid.validate().is_err());

        let mut invalid = case.clone();
        invalid.grading.must_include_any = vec![vec![]];
        assert!(invalid.validate().is_err());

        let mut invalid = case.clone();
        invalid.grading.must_include_any = vec![vec![String::new()]];
        assert!(invalid.validate().is_err());

        let mut valid = case;
        valid.grading.must_include_any = vec![vec!["a".to_owned(), "b".to_owned()]];
        valid.validate().expect("valid must_include_any group");
    }

    #[test]
    fn loader_tolerates_missing_optional_fields_and_unknown_world_keys() {
        let json = r#"{
          "schema_version": 2,
          "id": "FACTS-W-SHOULD-99",
          "memory_type": "FACTS",
          "quadrant": "W-SHOULD",
          "world": {"unknown_world_key": 1},
          "traces": [
            {"id":"W1","role":"write","bot":"bot_a","thread":"w","steps":[
              {"role":"user","text":"u"},{"role":"assistant","text":"a"}
            ]},
            {"id":"R1","role":"read","bot":"bot_a","thread":"r","steps":[],
             "eval_turn":{"user":"q"}}
          ],
          "grading": {"must_include": [], "must_exclude": []}
        }"#;
        let case: Case = serde_json::from_str(json).expect("parse");
        case.validate().expect("valid");
        assert!(case.tools.is_empty());
        assert!(case.grading.manual_rubric.is_empty());
    }

    #[test]
    fn select_cases_preserves_requested_order_and_rejects_unknown_or_duplicate() {
        let a: Case = serde_json::from_str(&minimal_case_json()).expect("parse");
        let mut b = a.clone();
        b.id = "FACTS-W-SHOULD-98".to_owned();
        let cases = vec![a.clone(), b.clone()];
        let selected =
            select_cases(cases.clone(), &[b.id.clone(), a.id.clone()]).expect("selected");
        assert_eq!(selected[0].id, b.id);
        assert_eq!(selected[1].id, a.id);
        assert!(select_cases(cases.clone(), &["missing".to_owned()]).is_err());
        assert!(select_cases(cases.clone(), &[a.id.clone(), a.id.clone()]).is_err());
        assert_eq!(select_cases(cases, &[]).expect("all").len(), 2);
    }
}
