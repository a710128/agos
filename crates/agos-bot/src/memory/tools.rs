//! Constructible read-only memory tool definitions and handler plus a generic
//! `ToolHook` adapter for P2 injection.
//!
//! Spec: docs/architecture/memory-retrieval.md, docs/architecture/tools.md,
//! docs/architecture/memory-store.md
//!
//! P1 provides the tool definitions and handler only: no kernel hook
//! registration, no background task wiring, and no context injection. All
//! results use logical references and never expose physical disk paths.

use std::sync::Arc;

use agos_domain::events::ToolCompletedStatusPayload;
use agos_domain::{Bot, BotId, ErrorInfo, ThreadId, Timestamp};
use agos_thread::{
    HookHost, ToolHook, ToolOutcomeInput, ToolSpec, ToolStartContext, ToolWaitability,
};
use serde_json::{Map, Value, json};

use crate::memory::entry::MemoryEntry;
use crate::memory::error::{MemoryError, MemoryResult};
use crate::memory::journal::{JournalHit, JournalQuery, JournalRecordView};
use crate::memory::paths::MemoryCategory;
use crate::memory::store::{
    EntryDetail, EntryListQuery, EntrySearchQuery, EntrySummary, LogicalFileSummary, MemoryStore,
};

/// Read-only tool name: list entries/files/index summaries.
pub const TOOL_MEMORY_LIST: &str = "memory_list";
/// Read-only tool name: read an entry by ID/ref or entries in a logical file.
pub const TOOL_MEMORY_READ: &str = "memory_read";
/// Read-only tool name: search active memory entries.
pub const TOOL_MEMORY_SEARCH: &str = "memory_search";
/// Read-only tool name: search journal summaries.
pub const TOOL_MEMORY_JOURNAL_SEARCH: &str = "memory_journal_search";
/// Read-only tool name: read journal records by date/thread/turn/line.
pub const TOOL_MEMORY_JOURNAL_READ: &str = "memory_journal_read";

/// All read-only memory tool names in deterministic order.
pub const MEMORY_TOOL_NAMES: [&str; 5] = [
    TOOL_MEMORY_LIST,
    TOOL_MEMORY_READ,
    TOOL_MEMORY_SEARCH,
    TOOL_MEMORY_JOURNAL_SEARCH,
    TOOL_MEMORY_JOURNAL_READ,
];

/// Whether a tool name belongs to the read-only memory tool set.
pub fn is_memory_tool(name: &str) -> bool {
    MEMORY_TOOL_NAMES.contains(&name)
}

/// Read-only memory tool handler bound to one Bot's [`MemoryStore`].
#[derive(Clone)]
pub struct MemoryToolHandler {
    store: Arc<MemoryStore>,
}

impl MemoryToolHandler {
    /// Construct a handler over a Bot memory store.
    pub fn new(store: Arc<MemoryStore>) -> Self {
        Self { store }
    }

    /// Return the read-only tool definitions (all `NonWaitable`).
    pub fn tool_specs(&self) -> Vec<ToolSpec> {
        memory_tool_specs()
    }

    /// Execute a read-only tool on behalf of `caller_bot_id`.
    ///
    /// The store's Bot status gate still applies (`mark_bot_deleted` makes all
    /// tool calls fail). Cross-Bot callers are rejected without leaking any
    /// namespace details.
    pub fn execute(
        &self,
        caller_bot_id: &BotId,
        tool_name: &str,
        input: &Value,
    ) -> MemoryResult<Value> {
        if caller_bot_id != self.store.owner_bot_id() {
            return Err(MemoryError::CrossBotAccess);
        }
        let proxy = Bot::new(
            self.store.owner_bot_id().clone(),
            None,
            Timestamp::from_unix_millis(0),
        );
        self.execute_with_bot(&proxy, tool_name, input)
    }

    /// Execute a read-only tool on behalf of an explicit caller Bot entity
    /// (enforcing both identity and Bot lifecycle status).
    pub fn execute_for_bot(
        &self,
        caller: &Bot,
        tool_name: &str,
        input: &Value,
    ) -> MemoryResult<Value> {
        self.execute_with_bot(caller, tool_name, input)
    }

    fn execute_with_bot(
        &self,
        caller: &Bot,
        tool_name: &str,
        input: &Value,
    ) -> MemoryResult<Value> {
        let object = input_object(input)?;
        match tool_name {
            TOOL_MEMORY_LIST => self.tool_list(caller, object),
            TOOL_MEMORY_READ => self.tool_read(caller, object),
            TOOL_MEMORY_SEARCH => self.tool_search(caller, object),
            TOOL_MEMORY_JOURNAL_SEARCH => self.tool_journal_search(caller, object),
            TOOL_MEMORY_JOURNAL_READ => self.tool_journal_read(caller, object),
            _ => Err(MemoryError::InvalidEntry(
                "unknown or non-readonly memory tool".to_owned(),
            )),
        }
    }

    fn tool_list(&self, caller: &Bot, object: &Map<String, Value>) -> MemoryResult<Value> {
        let query = EntryListQuery {
            category: optional_category(object, "category")?,
            include_inactive: optional_bool(object, "include_inactive")?.unwrap_or(false),
            status: match optional_string(object, "status")? {
                Some(status) => Some(
                    crate::memory::entry::MemoryStatus::parse(&status)
                        .map_err(|error| MemoryError::InvalidEntry(error.to_string()))?,
                ),
                None => None,
            },
            scope: match optional_string(object, "scope")? {
                Some(scope) => Some(
                    crate::memory::entry::MemoryScope::parse(&scope)
                        .map_err(|error| MemoryError::InvalidEntry(error.to_string()))?,
                ),
                None => None,
            },
            limit: optional_usize(object, "limit")?,
        };
        let entries = self.store.list_entries(caller, &query)?;
        let files = self.store.list_files(caller)?;
        let index = self.store.index_snapshot(caller)?;
        Ok(json!({
            "entries": entries.iter().map(entry_summary_json).collect::<Vec<_>>(),
            "files": files.iter().map(file_summary_json).collect::<Vec<_>>(),
            "index": {
                "entry_count": index.entries.len(),
                "journal_count": index.journal.len(),
            },
        }))
    }

    fn tool_read(&self, caller: &Bot, object: &Map<String, Value>) -> MemoryResult<Value> {
        if let Some(path_value) = optional_string(object, "path")? {
            let path = crate::memory::paths::MemoryPath::parse(&path_value)?;
            if !path.is_entry_file() {
                return Err(MemoryError::InvalidPath(
                    "memory_read path must be an entry file".to_owned(),
                ));
            }
            let entries = self.store.read_file_entries(caller, &path)?;
            return Ok(json!({
                "path": path.to_logical_string(),
                "entries": entries.iter().map(entry_detail_json).collect::<Vec<_>>(),
                "count": entries.len(),
            }));
        }
        let locator = if let Some(id) = optional_string(object, "id")? {
            id
        } else if let Some(reference) = optional_string(object, "ref")? {
            reference
        } else {
            return Err(MemoryError::InvalidEntry(
                "memory_read requires id, ref, or path".to_owned(),
            ));
        };
        let detail = self.store.read_entry(caller, &locator)?;
        Ok(entry_detail_json(&detail))
    }

    fn tool_search(&self, caller: &Bot, object: &Map<String, Value>) -> MemoryResult<Value> {
        let query_text = required_string(object, "query")?;
        let query = EntrySearchQuery {
            query: query_text,
            category: optional_category(object, "category")?,
            limit: optional_usize(object, "limit")?,
            today: optional_string(object, "today")?,
        };
        let matches = self.store.search_entries(caller, &query)?;
        Ok(json!({
            "matches": matches.iter().map(entry_summary_json).collect::<Vec<_>>(),
            "count": matches.len(),
        }))
    }

    fn tool_journal_search(
        &self,
        caller: &Bot,
        object: &Map<String, Value>,
    ) -> MemoryResult<Value> {
        let query = JournalQuery {
            date: optional_string(object, "date")?,
            date_from: optional_string(object, "date_from")?,
            date_to: optional_string(object, "date_to")?,
            thread_id: optional_string(object, "thread_id")?,
            turn_id: optional_string(object, "turn_id")?,
            keyword: optional_string(object, "keyword")?,
            limit: optional_usize(object, "limit")?,
        };
        let hits = self.store.search_journal(caller, &query)?;
        Ok(json!({
            "hits": hits.iter().map(journal_hit_json).collect::<Vec<_>>(),
            "count": hits.len(),
        }))
    }

    fn tool_journal_read(&self, caller: &Bot, object: &Map<String, Value>) -> MemoryResult<Value> {
        let date = required_string(object, "date")?;
        let line = optional_usize(object, "line")?;
        let query = JournalQuery {
            date: Some(date),
            date_from: None,
            date_to: None,
            thread_id: optional_string(object, "thread_id")?,
            turn_id: optional_string(object, "turn_id")?,
            keyword: optional_string(object, "keyword")?,
            limit: optional_usize(object, "limit")?,
        };
        let records = self.store.read_journal(caller, &query, line)?;
        Ok(json!({
            "records": records.iter().map(journal_record_json).collect::<Vec<_>>(),
            "count": records.len(),
        }))
    }
}

/// `ToolHook` adapter exposing the read-only memory tools.
///
/// P1 does not register this hook in the kernel; P2 performs fixed-order
/// injection. Only calls whose tool name belongs to the memory tool set are
/// handled here.
pub struct MemoryToolHook {
    handler: MemoryToolHandler,
}

impl MemoryToolHook {
    /// Construct a tool hook over one Bot memory store.
    pub fn new(store: Arc<MemoryStore>) -> Self {
        Self {
            handler: MemoryToolHandler::new(store),
        }
    }

    /// Access the underlying handler.
    pub fn handler(&self) -> &MemoryToolHandler {
        &self.handler
    }
}

impl ToolHook for MemoryToolHook {
    fn tool_specs(&self, _thread_id: &ThreadId) -> Vec<ToolSpec> {
        self.handler.tool_specs()
    }

    fn start_tool_calls(&self, ctx: ToolStartContext, host: Arc<dyn HookHost>) {
        for call in ctx.calls {
            if !is_memory_tool(&call.tool_name) {
                continue;
            }
            let handler = self.handler.clone();
            let bot_id = ctx.bot_id.clone();
            let thread_id = ctx.thread_id.clone();
            let host_task = Arc::clone(&host);
            let task_name = format!("agos-memory-{}", call.call_id);
            host.spawn_blocking(
                task_name,
                Box::new(move || {
                    let result = handler.execute(&bot_id, &call.tool_name, &call.input);
                    let Some(thread) = host_task.thread(&thread_id) else {
                        return;
                    };
                    let outcome = match result {
                        Ok(value) => ToolOutcomeInput {
                            call_id: call.call_id.clone(),
                            status: ToolCompletedStatusPayload::Ok,
                            result: Some(value.clone()),
                            error: None,
                            content: serde_json::to_string(&value)
                                .unwrap_or_else(|_| "{}".to_owned()),
                            duration_ms: 0,
                            auto_checkpoint: true,
                        },
                        Err(error) => {
                            let info = ErrorInfo::non_retryable(error.code(), error.to_string());
                            let payload = json!({
                                "error": {
                                    "code": info.agos_code,
                                    "message": info.message,
                                    "retryable": false,
                                }
                            });
                            ToolOutcomeInput {
                                call_id: call.call_id.clone(),
                                status: ToolCompletedStatusPayload::Error,
                                result: Some(payload.clone()),
                                error: Some(info),
                                content: serde_json::to_string(&payload)
                                    .unwrap_or_else(|_| "{}".to_owned()),
                                duration_ms: 0,
                                auto_checkpoint: true,
                            }
                        }
                    };
                    let _ = thread.on_tool_result(outcome);
                }),
            );
        }
    }
}

/// Build the read-only memory tool definitions.
pub fn memory_tool_specs() -> Vec<ToolSpec> {
    vec![
        ToolSpec::new(
            TOOL_MEMORY_LIST,
            json!({
                "type": "object",
                "properties": {
                    "category": {"type": "string", "enum": ["rules", "knowledge", "facts"]},
                    "include_inactive": {"type": "boolean"},
                    "status": {"type": "string", "enum": ["active", "superseded", "archived", "retired"]},
                    "scope": {"type": "string"},
                    "limit": {"type": "integer", "minimum": 1}
                },
                "additionalProperties": false
            }),
            ToolWaitability::NonWaitable,
        )
        .with_description(
            "List read-only memory entry summaries, logical files, and derived index counts.",
        ),
        ToolSpec::new(
            TOOL_MEMORY_READ,
            json!({
                "type": "object",
                "properties": {
                    "id": {"type": "string"},
                    "ref": {"type": "string"},
                    "path": {"type": "string"}
                },
                "additionalProperties": false
            }),
            ToolWaitability::NonWaitable,
        )
        .with_description(
            "Read one memory entry by ID/logical reference, or all entries in one logical file.",
        ),
        ToolSpec::new(
            TOOL_MEMORY_SEARCH,
            json!({
                "type": "object",
                "properties": {
                    "query": {"type": "string"},
                    "category": {"type": "string", "enum": ["rules", "knowledge", "facts"]},
                    "limit": {"type": "integer", "minimum": 1},
                    "today": {"type": "string"}
                },
                "required": ["query"],
                "additionalProperties": false
            }),
            ToolWaitability::NonWaitable,
        )
        .with_description("Search active memory entries by case-insensitive text query."),
        ToolSpec::new(
            TOOL_MEMORY_JOURNAL_SEARCH,
            json!({
                "type": "object",
                "properties": {
                    "date": {"type": "string"},
                    "date_from": {"type": "string"},
                    "date_to": {"type": "string"},
                    "thread_id": {"type": "string"},
                    "turn_id": {"type": "string"},
                    "keyword": {"type": "string"},
                    "limit": {"type": "integer", "minimum": 1}
                },
                "additionalProperties": false
            }),
            ToolWaitability::NonWaitable,
        )
        .with_description("Search daily journal summaries by date/thread/turn/keyword."),
        ToolSpec::new(
            TOOL_MEMORY_JOURNAL_READ,
            json!({
                "type": "object",
                "properties": {
                    "date": {"type": "string"},
                    "line": {"type": "integer", "minimum": 1},
                    "thread_id": {"type": "string"},
                    "turn_id": {"type": "string"},
                    "keyword": {"type": "string"},
                    "limit": {"type": "integer", "minimum": 1}
                },
                "required": ["date"],
                "additionalProperties": false
            }),
            ToolWaitability::NonWaitable,
        )
        .with_description("Read journal records for one date, optionally filtered by line/thread/turn."),
    ]
}

fn input_object(input: &Value) -> MemoryResult<&Map<String, Value>> {
    input
        .as_object()
        .ok_or_else(|| MemoryError::InvalidEntry("tool input must be a JSON object".to_owned()))
}

fn required_string(object: &Map<String, Value>, key: &str) -> MemoryResult<String> {
    match object.get(key) {
        Some(Value::String(value)) => Ok(value.clone()),
        Some(_) => Err(MemoryError::InvalidEntry(format!(
            "tool field {key} must be a string"
        ))),
        None => Err(MemoryError::InvalidEntry(format!(
            "tool field {key} is required"
        ))),
    }
}

fn optional_string(object: &Map<String, Value>, key: &str) -> MemoryResult<Option<String>> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(MemoryError::InvalidEntry(format!(
            "tool field {key} must be a string"
        ))),
    }
}

fn optional_bool(object: &Map<String, Value>, key: &str) -> MemoryResult<Option<bool>> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(value)) => Ok(Some(*value)),
        Some(_) => Err(MemoryError::InvalidEntry(format!(
            "tool field {key} must be a boolean"
        ))),
    }
}

fn optional_usize(object: &Map<String, Value>, key: &str) -> MemoryResult<Option<usize>> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(number)) => {
            let value = number.as_u64().ok_or_else(|| {
                MemoryError::InvalidEntry(format!("tool field {key} must be a positive integer"))
            })?;
            usize::try_from(value)
                .map(Some)
                .map_err(|_| MemoryError::InvalidEntry(format!("tool field {key} is out of range")))
        }
        Some(_) => Err(MemoryError::InvalidEntry(format!(
            "tool field {key} must be a positive integer"
        ))),
    }
}

fn optional_category(
    object: &Map<String, Value>,
    key: &str,
) -> MemoryResult<Option<MemoryCategory>> {
    match optional_string(object, key)? {
        None => Ok(None),
        Some(value) => MemoryCategory::parse(&value)
            .map(Some)
            .ok_or_else(|| MemoryError::InvalidEntry("tool category is invalid".to_owned())),
    }
}

fn entry_summary_json(summary: &EntrySummary) -> Value {
    json!({
        "id": &summary.id,
        "category": summary.category.store_name(),
        "date": &summary.date,
        "status": summary.status.as_str(),
        "scope": &summary.scope,
        "origin": summary.origin.as_str(),
        "tags": &summary.tags,
        "pinned": summary.pinned,
        "user": summary.user,
        "title": &summary.title,
        "snippet": &summary.snippet,
        "logical_ref": format!("{}#{}", summary.logical_path, summary.id),
        "logical_path": &summary.logical_path,
        "line_start": summary.line_start,
        "line_end": summary.line_end,
    })
}

fn entry_json(entry: &MemoryEntry) -> Value {
    json!({
        "id": entry.id.to_canonical_string(),
        "category": entry.id.category().store_name(),
        "date": &entry.date,
        "status": entry.status.as_str(),
        "scope": entry.scope.to_canonical_string(),
        "origin": entry.origin.as_str(),
        "src": &entry.src,
        "confirmed": &entry.confirmed,
        "replaces": entry.replaces.map(|id| id.to_canonical_string()),
        "supersedes": entry.supersedes.map(|id| id.to_canonical_string()),
        "by": entry.by.map(|id| id.to_canonical_string()),
        "tags": &entry.tags,
        "expires": &entry.expires,
        "pinned": entry.pinned,
        "user": entry.user,
        "title": &entry.title,
        "body": &entry.body,
    })
}

fn entry_detail_json(detail: &EntryDetail) -> Value {
    let mut value = entry_json(&detail.entry);
    if let Some(object) = value.as_object_mut() {
        object.insert(
            "reference".to_owned(),
            Value::String(detail.reference.clone()),
        );
        object.insert(
            "logical_path".to_owned(),
            Value::String(detail.logical_path.clone()),
        );
        object.insert("line_start".to_owned(), json!(detail.line_start));
        object.insert("line_end".to_owned(), json!(detail.line_end));
    }
    value
}

fn file_summary_json(summary: &LogicalFileSummary) -> Value {
    json!({
        "logical_path": &summary.logical_path,
        "category": summary.category.map(MemoryCategory::store_name),
        "entry_ids": &summary.entry_ids,
        "journal_dates": &summary.journal_dates,
    })
}

fn journal_hit_json(hit: &JournalHit) -> Value {
    json!({
        "id": &hit.id,
        "date": &hit.date,
        "line": hit.line,
        "logical_ref": format!("{}#{}", hit.logical_path, hit.line),
        "logical_path": &hit.logical_path,
        "ts": hit.ts,
        "kind": &hit.kind,
        "thread_id": &hit.thread_id,
        "turn_id": &hit.turn_id,
        "summary": &hit.summary,
        "outcome": &hit.outcome,
        "message_ids": &hit.message_ids,
        "source_refs": &hit.source_refs,
    })
}

fn journal_record_json(view: &JournalRecordView) -> Value {
    let record = &view.record;
    json!({
        "schema_version": record.schema_version,
        "id": &record.id,
        "date": &record.date,
        "ts": record.ts,
        "kind": &record.kind,
        "bot_id": &record.bot_id,
        "thread_id": &record.thread_id,
        "turn_id": &record.turn_id,
        "trigger_message_id": &record.trigger_message_id,
        "message_ids": &record.message_ids,
        "source_refs": &record.source_refs,
        "summary": &record.summary,
        "outcome": &record.outcome,
        "confirmation": &record.confirmation,
        "candidate_types": &record.candidate_types,
        "prompt_version": &record.prompt_version,
        "extractor_version": &record.extractor_version,
        "logical_ref": format!("{}#{}", view.logical_path, view.line),
        "logical_path": &view.logical_path,
        "line": view.line,
    })
}
