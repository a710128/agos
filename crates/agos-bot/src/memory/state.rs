//! Persistent `state.json` schema: `next_ids`, pending collector manifests, tidy state.
//!
//! Spec: docs/architecture/memory-store.md

use crate::memory::model::{EntryKind, PagePath, is_valid_date};
use agos_domain::{MessageId, ThreadId, ToolCallId, TurnId};
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;

/// Memory schema version for `state.json` and redo transaction records.
pub const MEMORY_SCHEMA_VERSION: u32 = 2;
/// Journal line schema version.
pub const JOURNAL_SCHEMA_VERSION: u32 = 1;

/// Monotonic next identifier numbers per entry kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NextIds {
    /// Next `R-` number.
    pub rules: u64,
    /// Next `F-` number.
    pub facts: u64,
    /// Next `K-` number.
    pub knowledge: u64,
}

impl Default for NextIds {
    fn default() -> Self {
        Self {
            rules: 1,
            facts: 1,
            knowledge: 1,
        }
    }
}

impl NextIds {
    /// Current next number for a kind.
    pub fn get(&self, kind: EntryKind) -> u64 {
        match kind {
            EntryKind::Rules => self.rules,
            EntryKind::Facts => self.facts,
            EntryKind::Knowledge => self.knowledge,
        }
    }

    /// Set the next number for a kind.
    pub fn set(&mut self, kind: EntryKind, value: u64) {
        match kind {
            EntryKind::Rules => self.rules = value,
            EntryKind::Facts => self.facts = value,
            EntryKind::Knowledge => self.knowledge = value,
        }
    }

    /// Raise the floor to at least `minimum`.
    pub fn raise_to(&mut self, kind: EntryKind, minimum: u64) {
        if self.get(kind) < minimum {
            self.set(kind, minimum);
        }
    }

    /// Allocate one number and advance the counter.
    pub fn allocate(&mut self, kind: EntryKind) -> u64 {
        let value = self.get(kind);
        self.set(kind, value.saturating_add(1));
        value
    }

    /// Validate that all counters are positive.
    pub fn validate(&self) -> Result<(), StateError> {
        if self.rules == 0 || self.facts == 0 || self.knowledge == 0 {
            return Err(StateError::Corrupt("next_ids must be >= 1".to_owned()));
        }
        Ok(())
    }
}

/// Role recorded for a pending collector manifest message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PendingRole {
    /// User message.
    User,
    /// Client message.
    Client,
    /// Assistant/model message.
    Assistant,
    /// Tool result message.
    Tool,
}

impl PendingRole {
    /// Parse role text.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "user" => Some(Self::User),
            "client" => Some(Self::Client),
            "assistant" => Some(Self::Assistant),
            "tool" => Some(Self::Tool),
            _ => None,
        }
    }

    /// Canonical role text.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Client => "client",
            Self::Assistant => "assistant",
            Self::Tool => "tool",
        }
    }
}

/// One message reference with role inside a pending collector manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingMessage {
    /// Canonical message identifier.
    pub message_id: MessageId,
    /// Message role within the root turn.
    pub role: PendingRole,
}

/// Complete collector manifest persisted in `state.json` pending entries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingManifest {
    /// Source thread identifier.
    pub thread_id: ThreadId,
    /// Root turn identifier.
    pub root_turn_id: TurnId,
    /// All internal turn identifiers in the root turn.
    pub turn_ids: Vec<TurnId>,
    /// Triggering message identifier.
    pub trigger_message_id: MessageId,
    /// Final reply message identifier, when produced.
    pub reply_message_id: Option<MessageId>,
    /// Message references with roles.
    pub messages: Vec<PendingMessage>,
    /// Tool call identifiers.
    pub tool_call_ids: Vec<ToolCallId>,
    /// Root turn date (`YYYY-MM-DD`).
    pub date: String,
    /// Collector dispatch attempt count.
    pub attempts: u32,
}

impl PendingManifest {
    /// Validate manifest fields.
    pub fn validate(&self) -> Result<(), StateError> {
        if !is_valid_date(&self.date) {
            return Err(StateError::Corrupt(format!(
                "pending manifest has invalid date {:?}",
                self.date
            )));
        }
        const MAX_IDS: usize = 100_000;
        if self.turn_ids.len() > MAX_IDS
            || self.messages.len() > MAX_IDS
            || self.tool_call_ids.len() > MAX_IDS
        {
            return Err(StateError::Corrupt(
                "pending manifest is too large".to_owned(),
            ));
        }
        Ok(())
    }

    fn to_json(&self) -> Value {
        json!({
            "thread_id": self.thread_id.as_str(),
            "root_turn_id": self.root_turn_id.as_str(),
            "turn_ids": self.turn_ids.iter().map(|id| id.as_str()).collect::<Vec<_>>(),
            "trigger_message_id": self.trigger_message_id.as_str(),
            "reply_message_id": self.reply_message_id.as_ref().map(|id| id.as_str()),
            "message_ids": self.messages.iter().map(|message| json!({
                "id": message.message_id.as_str(),
                "role": message.role.as_str(),
            })).collect::<Vec<_>>(),
            "tool_call_ids": self.tool_call_ids.iter().map(|id| id.as_str()).collect::<Vec<_>>(),
            "date": self.date,
            "attempts": self.attempts,
        })
    }

    fn from_json(value: &Value) -> Result<Self, StateError> {
        let object = strict_object(
            value,
            "pending manifest",
            &[
                "thread_id",
                "root_turn_id",
                "turn_ids",
                "trigger_message_id",
                "reply_message_id",
                "message_ids",
                "tool_call_ids",
                "date",
                "attempts",
            ],
        )?;
        let thread_id = parse_thread_id(require_str(object, "thread_id")?)?;
        let root_turn_id = parse_turn_id(require_str(object, "root_turn_id")?)?;
        let trigger_message_id = parse_message_id(require_str(object, "trigger_message_id")?)?;
        let reply_message_id = match object.get("reply_message_id") {
            Some(Value::Null) | None => {
                if !object.contains_key("reply_message_id") {
                    return Err(StateError::Corrupt(
                        "missing pending field reply_message_id".to_owned(),
                    ));
                }
                None
            }
            Some(Value::String(value)) => Some(parse_message_id(value)?),
            Some(_) => {
                return Err(StateError::Corrupt(
                    "pending reply_message_id must be string or null".to_owned(),
                ));
            }
        };
        let turn_ids = parse_array(object, "turn_ids")?
            .iter()
            .map(|value| match value {
                Value::String(text) => parse_turn_id(text),
                _ => Err(StateError::Corrupt(
                    "turn_ids must contain strings".to_owned(),
                )),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let tool_call_ids = parse_array(object, "tool_call_ids")?
            .iter()
            .map(|value| match value {
                Value::String(text) => ToolCallId::parse(text)
                    .map_err(|_| StateError::Corrupt(format!("invalid tool call id {text:?}"))),
                _ => Err(StateError::Corrupt(
                    "tool_call_ids must contain strings".to_owned(),
                )),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut messages = Vec::new();
        for value in parse_array(object, "message_ids")? {
            let item = strict_object(value, "pending message", &["id", "role"])?;
            let message_id = parse_message_id(require_str(item, "id")?)?;
            let role_text = require_str(item, "role")?;
            let role = PendingRole::parse(role_text).ok_or_else(|| {
                StateError::Corrupt(format!("invalid pending message role {role_text:?}"))
            })?;
            messages.push(PendingMessage { message_id, role });
        }
        let date = require_str(object, "date")?.to_owned();
        let attempts = match object.get("attempts") {
            Some(Value::Number(number)) => number
                .as_u64()
                .and_then(|value| u32::try_from(value).ok())
                .ok_or_else(|| StateError::Corrupt("invalid attempts field".to_owned()))?,
            _ => return Err(StateError::Corrupt("invalid attempts field".to_owned())),
        };
        let manifest = Self {
            thread_id,
            root_turn_id,
            turn_ids,
            trigger_message_id,
            reply_message_id,
            messages,
            tool_call_ids,
            date,
            attempts,
        };
        manifest.validate()?;
        Ok(manifest)
    }
}

/// Phase of a persisted tidy run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TidyPhase {
    /// Active page units, ordered by kind then logical page path.
    Pages,
    /// Journal date-window units, ordered by kind then date window.
    Journal,
    /// All units committed; the next atomic batch advances the watermark and clears the run.
    Finalize,
}

impl TidyPhase {
    /// Canonical JSON token.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pages => "pages",
            Self::Journal => "journal",
            Self::Finalize => "finalize",
        }
    }

    /// Parse a JSON token.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "pages" => Some(Self::Pages),
            "journal" => Some(Self::Journal),
            "finalize" => Some(Self::Finalize),
            _ => None,
        }
    }
}

/// One tidy unit position persisted with a tidy run cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TidyUnit {
    /// Entry kind being tidied.
    pub kind: EntryKind,
    /// Page within the kind, when scoped to a page.
    pub page: Option<PagePath>,
    /// Inclusive journal date window start.
    pub date_from: Option<String>,
    /// Inclusive journal date window end.
    pub date_to: Option<String>,
}

impl TidyUnit {
    /// Validate unit fields.
    pub fn validate(&self) -> Result<(), StateError> {
        if let Some(page) = &self.page {
            if page.kind() != self.kind {
                return Err(StateError::Corrupt(
                    "tidy unit page kind mismatch".to_owned(),
                ));
            }
            if page.is_archive() {
                return Err(StateError::Corrupt(
                    "tidy unit must not target archive page".to_owned(),
                ));
            }
            if self.date_from.is_some() || self.date_to.is_some() {
                return Err(StateError::Corrupt(
                    "tidy page unit must not carry a journal date window".to_owned(),
                ));
            }
        }
        match (&self.date_from, &self.date_to) {
            (None, None) => {}
            (Some(from), Some(to)) => {
                if let Some(page) = &self.page {
                    let _ = page;
                }
                if !is_valid_date(from) {
                    return Err(StateError::Corrupt(
                        "invalid tidy unit date_from".to_owned(),
                    ));
                }
                if !is_valid_date(to) {
                    return Err(StateError::Corrupt("invalid tidy unit date_to".to_owned()));
                }
                if from > to {
                    return Err(StateError::Corrupt(
                        "tidy unit date range is reversed".to_owned(),
                    ));
                }
            }
            _ => {
                return Err(StateError::Corrupt(
                    "tidy unit date window requires both date_from and date_to".to_owned(),
                ));
            }
        }
        if self.page.is_none() && self.date_from.is_none() {
            return Err(StateError::Corrupt(
                "tidy journal unit requires a journal date window".to_owned(),
            ));
        }
        Ok(())
    }

    pub(crate) fn to_json(&self) -> Value {
        json!({
            "kind": self.kind.dir_name(),
            "page": self.page.as_ref().map(PagePath::as_str),
            "date_from": self.date_from,
            "date_to": self.date_to,
        })
    }

    fn from_json(value: &Value) -> Result<Self, StateError> {
        let object = strict_object(
            value,
            "tidy unit",
            &["kind", "page", "date_from", "date_to"],
        )?;
        let kind_text = require_str(object, "kind")?;
        let kind = EntryKind::from_name(kind_text)
            .ok_or_else(|| StateError::Corrupt(format!("invalid tidy unit kind {kind_text:?}")))?;
        let page = match object.get("page") {
            Some(Value::Null) | None => {
                if !object.contains_key("page") {
                    return Err(StateError::Corrupt(
                        "missing tidy unit field page".to_owned(),
                    ));
                }
                None
            }
            Some(Value::String(text)) => Some(
                PagePath::parse(text)
                    .map_err(|_| StateError::Corrupt(format!("invalid tidy unit page {text:?}")))?,
            ),
            Some(_) => {
                return Err(StateError::Corrupt(
                    "tidy unit page must be string or null".to_owned(),
                ));
            }
        };
        let date_field = |key: &str| -> Result<Option<String>, StateError> {
            match object.get(key) {
                Some(Value::Null) => Ok(None),
                Some(Value::String(text)) => Ok(Some(text.clone())),
                Some(_) => Err(StateError::Corrupt(format!(
                    "tidy unit {key} must be string or null"
                ))),
                None => Err(StateError::Corrupt(format!(
                    "missing tidy unit field {key}"
                ))),
            }
        };
        let unit = Self {
            kind,
            page,
            date_from: date_field("date_from")?,
            date_to: date_field("date_to")?,
        };
        unit.validate()?;
        Ok(unit)
    }
}

/// Persisted in-flight tidy run state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TidyRun {
    /// Complete local date (`YYYY-MM-DD`) this run advances the watermark to.
    pub target_date: String,
    /// Current phase of the run.
    pub phase: TidyPhase,
    /// Last committed unit (cursor); `None` means the current phase starts fresh.
    pub cursor: Option<TidyUnit>,
    /// Highest entry id number observed when the run started.
    pub snapshot_max_id: u64,
    /// Number of units already committed in this run.
    pub unit_seq: u64,
}

impl TidyRun {
    /// Validate run fields.
    pub fn validate(&self) -> Result<(), StateError> {
        if !is_valid_date(&self.target_date) {
            return Err(StateError::Corrupt(
                "tidy run has invalid target_date".to_owned(),
            ));
        }
        if let Some(unit) = &self.cursor {
            unit.validate()?;
            match self.phase {
                TidyPhase::Pages if unit.page.is_none() => {
                    return Err(StateError::Corrupt(
                        "pages phase cursor must be a page unit".to_owned(),
                    ));
                }
                TidyPhase::Journal if unit.page.is_some() => {
                    return Err(StateError::Corrupt(
                        "journal phase cursor must be a journal unit".to_owned(),
                    ));
                }
                TidyPhase::Finalize => {
                    return Err(StateError::Corrupt(
                        "finalize phase must not carry a cursor".to_owned(),
                    ));
                }
                _ => {}
            }
        }
        if self.phase == TidyPhase::Finalize && self.cursor.is_some() {
            return Err(StateError::Corrupt(
                "finalize phase must not carry a cursor".to_owned(),
            ));
        }
        Ok(())
    }

    /// Start a run targeting one complete local date.
    pub fn new_run(target_date: impl Into<String>, snapshot_max_id: u64) -> Self {
        Self {
            target_date: target_date.into(),
            phase: TidyPhase::Pages,
            cursor: None,
            snapshot_max_id,
            unit_seq: 0,
        }
    }

    pub(crate) fn to_json(&self) -> Value {
        json!({
            "target_date": self.target_date,
            "phase": self.phase.as_str(),
            "cursor": self.cursor.as_ref().map(TidyUnit::to_json),
            "snapshot_max_id": self.snapshot_max_id,
            "unit_seq": self.unit_seq,
        })
    }

    fn from_json(value: &Value) -> Result<Self, StateError> {
        let object = strict_object(
            value,
            "tidy run",
            &[
                "target_date",
                "phase",
                "cursor",
                "snapshot_max_id",
                "unit_seq",
            ],
        )?;
        let target_date = require_str(object, "target_date")?.to_owned();
        let phase_text = require_str(object, "phase")?;
        let phase = TidyPhase::parse(phase_text)
            .ok_or_else(|| StateError::Corrupt(format!("invalid tidy run phase {phase_text:?}")))?;
        let cursor = match object.get("cursor") {
            Some(Value::Null) | None => {
                if !object.contains_key("cursor") {
                    return Err(StateError::Corrupt(
                        "missing tidy run field cursor".to_owned(),
                    ));
                }
                None
            }
            Some(value) => Some(TidyUnit::from_json(value)?),
        };
        let snapshot_max_id = match object.get("snapshot_max_id") {
            Some(Value::Number(number)) => number
                .as_u64()
                .ok_or_else(|| StateError::Corrupt("invalid tidy snapshot_max_id".to_owned()))?,
            _ => {
                return Err(StateError::Corrupt(
                    "invalid tidy snapshot_max_id".to_owned(),
                ));
            }
        };
        let unit_seq = match object.get("unit_seq") {
            Some(Value::Number(number)) => number
                .as_u64()
                .ok_or_else(|| StateError::Corrupt("invalid tidy unit_seq".to_owned()))?,
            _ => return Err(StateError::Corrupt("invalid tidy unit_seq".to_owned())),
        };
        let run = Self {
            target_date,
            phase,
            cursor,
            snapshot_max_id,
            unit_seq,
        };
        run.validate()?;
        Ok(run)
    }
}

/// Persistent tidy state: watermark date and optional in-flight run.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TidyState {
    /// Last fully completed local date (`YYYY-MM-DD`).
    pub watermark: Option<String>,
    /// In-flight tidy run, when one is pending.
    pub run: Option<TidyRun>,
}

impl TidyState {
    fn validate(&self) -> Result<(), StateError> {
        if let Some(watermark) = &self.watermark
            && !is_valid_date(watermark)
        {
            return Err(StateError::Corrupt("invalid tidy watermark".to_owned()));
        }
        if let Some(run) = &self.run {
            run.validate()?;
        }
        Ok(())
    }

    fn to_json(&self) -> Value {
        json!({
            "watermark": self.watermark,
            "run": self.run.as_ref().map(TidyRun::to_json),
        })
    }

    fn from_json(value: &Value) -> Result<Self, StateError> {
        let object = strict_object(value, "tidy state", &["watermark", "run"])?;
        let watermark = match object.get("watermark") {
            Some(Value::Null) | None => {
                if !object.contains_key("watermark") {
                    return Err(StateError::Corrupt(
                        "missing tidy state field watermark".to_owned(),
                    ));
                }
                None
            }
            Some(Value::String(text)) => Some(text.clone()),
            Some(_) => {
                return Err(StateError::Corrupt(
                    "tidy watermark must be string or null".to_owned(),
                ));
            }
        };
        let run = match object.get("run") {
            Some(Value::Null) | None => {
                if !object.contains_key("run") {
                    return Err(StateError::Corrupt(
                        "missing tidy state field run".to_owned(),
                    ));
                }
                None
            }
            Some(value) => Some(TidyRun::from_json(value)?),
        };
        let state = Self { watermark, run };
        state.validate()?;
        Ok(state)
    }
}

/// Complete persistent memory state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct State {
    /// Schema version.
    pub schema_version: u32,
    /// Monotonic Bot memory revision (0 for a new store).
    pub revision: u64,
    /// Next entry identifier counters.
    pub next_ids: NextIds,
    /// Pending collector manifests.
    pub pending: Vec<PendingManifest>,
    /// Tidy watermark and run state.
    pub tidy: TidyState,
}

impl Default for State {
    fn default() -> Self {
        Self {
            schema_version: MEMORY_SCHEMA_VERSION,
            revision: 0,
            next_ids: NextIds::default(),
            pending: Vec::new(),
            tidy: TidyState::default(),
        }
    }
}

impl State {
    /// Validate all state fields.
    pub fn validate(&self) -> Result<(), StateError> {
        if self.schema_version != MEMORY_SCHEMA_VERSION {
            return Err(StateError::SchemaVersionMismatch {
                expected: MEMORY_SCHEMA_VERSION,
                found: self.schema_version,
            });
        }
        self.next_ids.validate()?;
        let mut identities = BTreeSet::new();
        for manifest in &self.pending {
            manifest.validate()?;
            if !identities.insert(manifest.root_turn_id.as_str().to_owned()) {
                return Err(StateError::Corrupt(
                    "duplicate pending root_turn_id".to_owned(),
                ));
            }
        }
        self.tidy.validate()?;
        Ok(())
    }

    /// Parse `state.json` text.
    pub fn from_json_str(text: &str) -> Result<Self, StateError> {
        let value: Value =
            serde_json::from_str(text).map_err(|error| StateError::Corrupt(error.to_string()))?;
        let object = strict_object(
            &value,
            "state",
            &["schema_version", "revision", "next_ids", "pending", "tidy"],
        )?;
        let schema_version = match object.get("schema_version") {
            Some(Value::Number(number)) => number
                .as_u64()
                .and_then(|value| u32::try_from(value).ok())
                .ok_or_else(|| StateError::Corrupt("invalid schema_version".to_owned()))?,
            _ => return Err(StateError::Corrupt("invalid schema_version".to_owned())),
        };
        if schema_version != MEMORY_SCHEMA_VERSION {
            return Err(StateError::SchemaVersionMismatch {
                expected: MEMORY_SCHEMA_VERSION,
                found: schema_version,
            });
        }
        let revision = object
            .get("revision")
            .and_then(Value::as_u64)
            .ok_or_else(|| StateError::Corrupt("invalid revision".to_owned()))?;
        let next_object = match object.get("next_ids") {
            Some(Value::Object(map)) => map,
            _ => return Err(StateError::Corrupt("invalid next_ids".to_owned())),
        };
        reject_unknown_keys(next_object, "next_ids", &["R", "F", "K"])?;
        let parse_counter = |key: &str| -> Result<u64, StateError> {
            let Some(value) = next_object.get(key) else {
                return Err(StateError::Corrupt(format!("missing next_ids field {key}")));
            };
            value
                .as_u64()
                .filter(|value| *value >= 1)
                .ok_or_else(|| StateError::Corrupt(format!("invalid next_ids {key}")))
        };
        let next_ids = NextIds {
            rules: parse_counter("R")?,
            facts: parse_counter("F")?,
            knowledge: parse_counter("K")?,
        };
        let pending = parse_array(object, "pending")?
            .iter()
            .map(PendingManifest::from_json)
            .collect::<Result<Vec<_>, _>>()?;
        let tidy = match object.get("tidy") {
            Some(value) => TidyState::from_json(value)?,
            None => return Err(StateError::Corrupt("missing tidy".to_owned())),
        };
        let state = Self {
            schema_version,
            revision,
            next_ids,
            pending,
            tidy,
        };
        state.validate()?;
        Ok(state)
    }

    /// Serialize `state.json` text deterministically with a trailing newline.
    pub fn to_json_string(&self) -> String {
        let value = json!({
            "schema_version": self.schema_version,
            "revision": self.revision,
            "next_ids": {
                "R": self.next_ids.rules,
                "F": self.next_ids.facts,
                "K": self.next_ids.knowledge,
            },
            "pending": self.pending.iter().map(PendingManifest::to_json).collect::<Vec<_>>(),
            "tidy": self.tidy.to_json(),
        });
        let mut text = serde_json::to_string(&value).expect("state JSON serialization");
        text.push('\n');
        text
    }
}

/// State parse or validation error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StateError {
    /// The state file is corrupt or violates the schema.
    Corrupt(String),
    /// The schema version does not match the supported version.
    SchemaVersionMismatch {
        /// Supported version.
        expected: u32,
        /// Version found in the document.
        found: u32,
    },
}

impl std::fmt::Display for StateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Corrupt(message) => write!(f, "corrupt memory state: {message}"),
            Self::SchemaVersionMismatch { expected, found } => write!(
                f,
                "memory schema_version mismatch: expected {expected}, found {found}; create a new memory store"
            ),
        }
    }
}

impl std::error::Error for StateError {}

fn strict_object<'a>(
    value: &'a Value,
    label: &str,
    allowed: &[&str],
) -> Result<&'a Map<String, Value>, StateError> {
    let Value::Object(object) = value else {
        return Err(StateError::Corrupt(format!("{label} must be an object")));
    };
    reject_unknown_keys(object, label, allowed)?;
    for key in allowed {
        if !object.contains_key(*key) {
            return Err(StateError::Corrupt(format!("missing {label} field {key}")));
        }
    }
    Ok(object)
}

fn reject_unknown_keys(
    object: &Map<String, Value>,
    label: &str,
    allowed: &[&str],
) -> Result<(), StateError> {
    for key in object.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(StateError::Corrupt(format!(
                "unknown {label} field {key:?}"
            )));
        }
    }
    Ok(())
}

fn require_str<'a>(object: &'a Map<String, Value>, key: &str) -> Result<&'a str, StateError> {
    match object.get(key) {
        Some(Value::String(text)) => Ok(text),
        _ => Err(StateError::Corrupt(format!("field {key} must be a string"))),
    }
}

fn parse_array<'a>(
    object: &'a Map<String, Value>,
    key: &str,
) -> Result<&'a Vec<Value>, StateError> {
    match object.get(key) {
        Some(Value::Array(values)) => Ok(values),
        _ => Err(StateError::Corrupt(format!("field {key} must be an array"))),
    }
}

fn parse_thread_id(value: &str) -> Result<ThreadId, StateError> {
    ThreadId::parse(value).map_err(|_| StateError::Corrupt(format!("invalid thread id {value:?}")))
}

fn parse_turn_id(value: &str) -> Result<TurnId, StateError> {
    TurnId::parse(value).map_err(|_| StateError::Corrupt(format!("invalid turn id {value:?}")))
}

fn parse_message_id(value: &str) -> Result<MessageId, StateError> {
    MessageId::parse(value)
        .map_err(|_| StateError::Corrupt(format!("invalid message id {value:?}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_domain::{DeterministicIdGenerator, IdGenerator};

    #[test]
    fn state_roundtrip_and_schema_version_error() {
        // INV-MEM-9: state schema carries next_ids, pending manifest, tidy watermark/run.
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let state = State {
            schema_version: MEMORY_SCHEMA_VERSION,
            revision: 7,
            next_ids: NextIds {
                rules: 4,
                facts: 2,
                knowledge: 9,
            },
            pending: vec![PendingManifest {
                thread_id: ids.next_thread_id(),
                root_turn_id: ids.next_turn_id(),
                turn_ids: vec![ids.next_turn_id()],
                trigger_message_id: ids.next_message_id(),
                reply_message_id: Some(ids.next_message_id()),
                messages: vec![PendingMessage {
                    message_id: ids.next_message_id(),
                    role: PendingRole::User,
                }],
                tool_call_ids: vec![ids.next_tool_call_id()],
                date: "2027-01-01".to_owned(),
                attempts: 1,
            }],
            tidy: TidyState {
                watermark: Some("2026-12-31".to_owned()),
                run: Some(TidyRun {
                    target_date: "2027-01-01".to_owned(),
                    phase: TidyPhase::Journal,
                    cursor: Some(TidyUnit {
                        kind: EntryKind::Facts,
                        page: None,
                        date_from: Some("2026-12-01".to_owned()),
                        date_to: Some("2026-12-31".to_owned()),
                    }),
                    snapshot_max_id: 12,
                    unit_seq: 3,
                }),
            },
        };
        let text = state.to_json_string();
        let parsed = State::from_json_str(&text).expect("parse state");
        assert_eq!(parsed, state);

        let mismatch = text.replace("\"schema_version\":2", "\"schema_version\":1");
        assert!(matches!(
            State::from_json_str(&mismatch),
            Err(StateError::SchemaVersionMismatch { .. })
        ));
        assert!(State::from_json_str("{bad").is_err());
    }
}
