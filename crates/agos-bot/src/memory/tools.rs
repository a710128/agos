//! Four read-only memory tools exposed as an `agos_thread::ToolSource`.
//!
//! Spec: docs/architecture/memory-retrieval.md

use crate::memory::model::{Entry, EntryId, EntryKind, EntryStatus, Page, PagePath};
use crate::memory::store::MemoryViewHandle;
use agos_domain::{
    BotId, EventPayload, HistoryQuery, JsonValue, LogicalHistory, MessageId, ThreadId, TurnId,
    TurnSettled, filter_history,
};
use agos_thread::{
    TaskContext, ToolCallRequest, ToolError, ToolExecution, ToolName, ToolSource, ToolSpec,
    Waitability,
};
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;
use std::sync::Arc;

/// Tool name: list memory entries/pages.
pub const TOOL_MEMORY_LIST: &str = "memory_list";
/// Tool name: read entries/pages by logical ref.
pub const TOOL_MEMORY_READ: &str = "memory_read";
/// Tool name: search active/selected memory entries by substring.
pub const TOOL_MEMORY_SEARCH: &str = "memory_search";
/// Tool name: read one thread's logical history read-only.
pub const TOOL_MEMORY_READ_HISTORY: &str = "memory_read_history";
/// All memory tool names (read-only; there are no memory write tools).
pub const MEMORY_TOOL_NAMES: [&str; 4] = [
    TOOL_MEMORY_LIST,
    TOOL_MEMORY_READ,
    TOOL_MEMORY_SEARCH,
    TOOL_MEMORY_READ_HISTORY,
];

const DEFAULT_LIMIT: usize = 20;
const MAX_LIMIT: usize = 100;
const DEFAULT_READ_CHARS: usize = 4_000;
const MAX_READ_CHARS: usize = 20_000;
const MAX_READ_REFS: usize = 16;
const DEFAULT_HISTORY_BEFORE: usize = 2;
const DEFAULT_HISTORY_AFTER: usize = 2;
const MAX_HISTORY_WINDOW: usize = 20;

/// History port injected into `memory_read_history`.
///
/// The real implementation (S5b/kernel) reads the thread's logical history,
/// including tombstoned threads; cross-bot access returns `Forbidden`.
pub trait HistoryPort: Send + Sync {
    /// Load the full logical history for one bot-owned thread.
    fn thread_history(
        &self,
        bot_id: &BotId,
        thread_id: &ThreadId,
    ) -> Result<LogicalHistory, HistoryPortError>;

    /// List thread identifiers owned by one bot (durable and live).
    fn bot_threads(&self, _bot_id: &BotId) -> Result<Vec<ThreadId>, HistoryPortError> {
        Ok(Vec::new())
    }

    /// List durable root turns that already reached terminal settlement.
    fn settled_root_turns(&self, _bot_id: &BotId) -> Result<Vec<TurnSettled>, HistoryPortError> {
        Ok(Vec::new())
    }
}

/// History port error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HistoryPortError {
    /// Thread is unknown.
    NotFound,
    /// Thread belongs to another bot or access is denied.
    Forbidden,
    /// History is currently unreadable.
    Unavailable(String),
}

impl std::fmt::Display for HistoryPortError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound => f.write_str("history target not found"),
            Self::Forbidden => f.write_str("history access forbidden"),
            Self::Unavailable(_) => f.write_str("history unavailable"),
        }
    }
}

impl std::error::Error for HistoryPortError {}

/// Tool source exposing the four read-only memory tools for one bot.
pub struct MemoryTools {
    bot_id: BotId,
    view: MemoryViewHandle,
    history: Arc<dyn HistoryPort>,
}

impl MemoryTools {
    /// Construct the read-only tool source for one bot.
    pub fn new(bot_id: BotId, view: MemoryViewHandle, history: Arc<dyn HistoryPort>) -> Self {
        Self {
            bot_id,
            view,
            history,
        }
    }

    fn spec_list() -> ToolSpec {
        ToolSpec::new(
            ToolName::new(TOOL_MEMORY_LIST),
            json_value(json!({
                "type": "object",
                "properties": {
                    "kind": {"type": "string", "enum": ["rules", "facts", "knowledge"]},
                    "status": {"type": "string", "enum": ["active", "superseded", "archived"]},
                    "page": {"type": "string", "description": "logical page ref"},
                    "include_pages": {"type": "boolean"},
                    "limit": {"type": "integer", "minimum": 1, "maximum": MAX_LIMIT},
                    "offset": {"type": "integer", "minimum": 0}
                },
                "additionalProperties": false
            })),
        )
        .with_description(
            "List memory entries by kind/status/page with logical refs and summaries (read-only).",
        )
        .with_waitability(Waitability::NonWaitable)
    }

    fn spec_read() -> ToolSpec {
        ToolSpec::new(
            ToolName::new(TOOL_MEMORY_READ),
            json_value(json!({
                "type": "object",
                "required": ["refs"],
                "properties": {
                    "refs": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "entry ids or page:<logical-page> refs"
                    },
                    "max_chars": {"type": "integer", "minimum": 1, "maximum": MAX_READ_CHARS},
                    "offset": {"type": "integer", "minimum": 0}
                },
                "additionalProperties": false
            })),
        )
        .with_description(
            "Read memory entries or logical pages by logical ref with character pagination (read-only).",
        )
        .with_waitability(Waitability::NonWaitable)
    }

    fn spec_search() -> ToolSpec {
        ToolSpec::new(
            ToolName::new(TOOL_MEMORY_SEARCH),
            json_value(json!({
                "type": "object",
                "required": ["query"],
                "properties": {
                    "query": {"type": "string"},
                    "kind": {"type": "string", "enum": ["rules", "facts", "knowledge"]},
                    "status": {"type": "string", "enum": ["active", "superseded", "archived"]},
                    "limit": {"type": "integer", "minimum": 1, "maximum": MAX_LIMIT}
                },
                "additionalProperties": false
            })),
        )
        .with_description("Substring search over memory entry summaries/bodies (read-only).")
        .with_waitability(Waitability::NonWaitable)
    }

    fn spec_read_history() -> ToolSpec {
        ToolSpec::new(
            ToolName::new(TOOL_MEMORY_READ_HISTORY),
            json_value(json!({
                "type": "object",
                "properties": {
                    "thread_id": {
                        "type": "string",
                        "description": "logical thread id; omit or pass current for the caller's thread"
                    },
                    "turn_id": {"type": "string", "description": "anchor turn id"},
                    "message_id": {"type": "string", "description": "anchor message id"},
                    "after_message_id": {
                        "type": "string",
                        "description": "forward paging anchor; return messages after this id"
                    },
                    "before_message_id": {
                        "type": "string",
                        "description": "backward paging anchor; return messages before this id"
                    },
                    "before": {"type": "integer", "minimum": 0, "maximum": MAX_HISTORY_WINDOW},
                    "after": {"type": "integer", "minimum": 0, "maximum": MAX_HISTORY_WINDOW},
                    "char_offset": {"type": "integer", "minimum": 0},
                    "max_chars": {"type": "integer", "minimum": 1, "maximum": MAX_READ_CHARS},
                    "limit": {"type": "integer", "minimum": 1, "maximum": MAX_LIMIT}
                },
                "additionalProperties": false
            })),
        )
        .with_description(
            "Read one thread's logical history around an anchor message/turn with before/after context and message-id paging (read-only; only the current thread or threads linked by active memory evidence are readable; tombstones readable).",
        )
        .with_waitability(Waitability::NonWaitable)
    }

    fn specs_all() -> Vec<ToolSpec> {
        vec![
            Self::spec_list(),
            Self::spec_read(),
            Self::spec_search(),
            Self::spec_read_history(),
        ]
    }

    /// All four read-only tool names as a policy allow set.
    pub fn read_only_tool_names() -> std::collections::BTreeSet<ToolName> {
        MEMORY_TOOL_NAMES
            .iter()
            .map(|name| ToolName::new(*name))
            .collect()
    }

    fn dispatch(&self, tool: &str, input: &Value, ctx: &TaskContext) -> Result<Value, ToolFailure> {
        if ctx.bot_id != self.bot_id {
            return Err(ToolFailure::new(
                "cross_bot",
                "memory access denied for caller bot identity",
            ));
        }
        let args = Args::new(input)?;
        match tool {
            TOOL_MEMORY_LIST => self.memory_list(args, ctx),
            TOOL_MEMORY_READ => self.memory_read(args, ctx),
            TOOL_MEMORY_SEARCH => self.memory_search(args, ctx),
            TOOL_MEMORY_READ_HISTORY => self.memory_read_history(args, ctx),
            _ => Err(ToolFailure::new("unknown_tool", "unknown memory tool")),
        }
    }

    fn memory_list(&self, mut args: Args, _ctx: &TaskContext) -> Result<Value, ToolFailure> {
        args.allow(&["kind", "status", "page", "include_pages", "limit", "offset"])?;
        let kind = args.opt_kind("kind")?;
        let status = match args.opt_str("status")? {
            Some(text) => EntryStatus::parse(&text)
                .ok_or_else(|| ToolFailure::new("invalid_request", "invalid status filter"))?,
            None => EntryStatus::Active,
        };
        let page_filter = match args.opt_str("page")? {
            Some(text) => Some(parse_page_path(&text)?),
            None => None,
        };
        let include_pages = args.opt_bool("include_pages")?.unwrap_or(false);
        let limit = parse_limit(args.opt_u64("limit")?)?;
        let offset = parse_offset(args.opt_u64("offset")?)?;

        let snapshot = self.view.snapshot();
        if !snapshot.is_available() {
            return Err(ToolFailure::new(
                "unavailable",
                "memory store is unavailable",
            ));
        }
        let mut rows: Vec<(PagePath, Entry)> = Vec::new();
        let mut page_catalog: Vec<Value> = Vec::new();
        if let Some(page_path) = page_filter {
            let page = self
                .load_page(&page_path)?
                .ok_or_else(|| ToolFailure::new("not_found", "requested memory page not found"))?;
            if kind.is_none_or(|kind| kind == page_path.kind()) && !page.degraded {
                for entry in &page.entries {
                    if entry_matches(entry, status, kind) {
                        rows.push((page_path.clone(), entry.clone()));
                    }
                }
            }
            page_catalog.push(page_json(&page_path, &page, status, kind));
        } else {
            let page_paths: Vec<PagePath> = if status == EntryStatus::Archived {
                snapshot.archive_pages().iter().cloned().collect()
            } else {
                snapshot.pages().keys().cloned().collect()
            };
            for page_path in page_paths {
                if let Some(kind) = kind
                    && page_path.kind() != kind
                {
                    continue;
                }
                let page = if page_path.is_archive() {
                    match self.load_page(&page_path)? {
                        Some(page) => page,
                        None => continue,
                    }
                } else {
                    match snapshot.page(&page_path) {
                        Some(page) => (**page).clone(),
                        None => continue,
                    }
                };
                if include_pages {
                    page_catalog.push(page_json(&page_path, &page, status, kind));
                }
                if page.degraded {
                    continue;
                }
                for entry in &page.entries {
                    if entry_matches(entry, status, kind) {
                        rows.push((page_path.clone(), entry.clone()));
                    }
                }
            }
        }
        rows.sort_by(|left, right| {
            left.0
                .cmp(&right.0)
                .then_with(|| left.1.id.number.cmp(&right.1.id.number))
        });
        let total = rows.len();
        let selected: Vec<(PagePath, Entry)> = rows.into_iter().skip(offset).take(limit).collect();
        let returned = selected.len();
        let next_offset = offset.saturating_add(returned);
        let has_more = next_offset < total;
        let items: Vec<Value> = selected
            .iter()
            .map(|(page, entry)| entry_json(page, entry))
            .collect();
        let mut result = Map::new();
        result.insert("items".to_owned(), Value::Array(items));
        result.insert("limit".to_owned(), json!(limit));
        result.insert("offset".to_owned(), json!(offset));
        result.insert("returned".to_owned(), json!(returned));
        result.insert("has_more".to_owned(), json!(has_more));
        result.insert(
            "next_offset".to_owned(),
            if has_more {
                json!(next_offset)
            } else {
                Value::Null
            },
        );
        if include_pages {
            result.insert("pages".to_owned(), Value::Array(page_catalog));
        }
        Ok(Value::Object(result))
    }

    fn memory_read(&self, mut args: Args, _ctx: &TaskContext) -> Result<Value, ToolFailure> {
        args.allow(&["refs", "max_chars", "offset"])?;
        let refs_value = args
            .get("refs")
            .cloned()
            .ok_or_else(|| ToolFailure::new("invalid_request", "refs is required"))?;
        let Value::Array(ref_values) = refs_value else {
            return Err(ToolFailure::new("invalid_request", "refs must be an array"));
        };
        if ref_values.is_empty() || ref_values.len() > MAX_READ_REFS {
            return Err(ToolFailure::new(
                "invalid_request",
                "refs must contain between 1 and 16 refs",
            ));
        }
        let max_chars = match args.opt_u64("max_chars")? {
            Some(value) => {
                if value == 0 || value > MAX_READ_CHARS as u64 {
                    return Err(ToolFailure::new(
                        "invalid_request",
                        "max_chars is out of range",
                    ));
                }
                value as usize
            }
            None => DEFAULT_READ_CHARS,
        };
        let offset = parse_offset(args.opt_u64("offset")?)?.min(usize::MAX / 2);
        let snapshot = self.view.snapshot();
        if !snapshot.is_available() {
            return Err(ToolFailure::new(
                "unavailable",
                "memory store is unavailable",
            ));
        }
        let mut items: Vec<Value> = Vec::new();
        let mut blocks: Vec<String> = Vec::new();
        for ref_value in ref_values {
            let Value::String(reference) = ref_value else {
                return Err(ToolFailure::new(
                    "invalid_request",
                    "refs must contain strings",
                ));
            };
            if let Some(page_part) = reference.strip_prefix("page:") {
                let page_path = parse_page_path(page_part)?;
                let page = self.load_page(&page_path)?.ok_or_else(|| {
                    ToolFailure::new("not_found", "requested memory page not found")
                })?;
                let text = page.render();
                blocks.push(format!("=== page:{} ===\n{}", page_path.as_str(), text));
                items.push(json!({
                    "ref": format!("page:{}", page_path.as_str()),
                    "type": "page",
                    "kind": page_path.kind().dir_name(),
                    "page": page_path.as_str(),
                    "degraded": page.degraded,
                    "entries": page.entries.len(),
                }));
            } else {
                let id = EntryId::parse(&reference)
                    .ok_or_else(|| ToolFailure::new("invalid_request", "invalid memory ref"))?;
                let located = self.find_entry(&snapshot, id)?;
                let Some((page_path, entry)) = located else {
                    return Err(ToolFailure::new(
                        "not_found",
                        "requested memory entry not found",
                    ));
                };
                let text = render_entry_text(&page_path, &entry);
                blocks.push(format!("=== {} ===\n{}", entry.id, text));
                items.push(json!({
                    "ref": entry.id.to_string(),
                    "type": "entry",
                    "kind": entry.id.kind.dir_name(),
                    "status": entry.status.as_str(),
                    "date": entry.date,
                    "origin": entry.origin.as_str(),
                    "pinned": entry.pinned,
                    "evidence": entry.evidence,
                    "summary": entry.summary(),
                    "page": page_path.as_str(),
                }));
            }
        }
        let combined = blocks.join("\n\n");
        let chars: Vec<char> = combined.chars().collect();
        let total_chars = chars.len();
        let start = offset.min(total_chars);
        let end = start.saturating_add(max_chars).min(total_chars);
        let text: String = chars[start..end].iter().collect();
        let next_char_offset = if end < total_chars { Some(end) } else { None };
        Ok(json!({
            "items": items,
            "text": text,
            "char_offset": start,
            "total_chars": total_chars,
            "next_char_offset": next_char_offset,
            "max_chars": max_chars,
        }))
    }

    fn memory_search(&self, mut args: Args, _ctx: &TaskContext) -> Result<Value, ToolFailure> {
        args.allow(&["query", "kind", "status", "limit"])?;
        let query = args
            .required_str("query")?
            .ok_or_else(|| ToolFailure::new("invalid_request", "query is required"))?;
        if query.is_empty() {
            return Err(ToolFailure::new(
                "invalid_request",
                "query must not be empty",
            ));
        }
        let kind = args.opt_kind("kind")?;
        let status = match args.opt_str("status")? {
            Some(text) => EntryStatus::parse(&text)
                .ok_or_else(|| ToolFailure::new("invalid_request", "invalid status filter"))?,
            None => EntryStatus::Active,
        };
        let limit = parse_limit(args.opt_u64("limit")?)?;
        let snapshot = self.view.snapshot();
        if !snapshot.is_available() {
            return Err(ToolFailure::new(
                "unavailable",
                "memory store is unavailable",
            ));
        }
        let needle = query.to_lowercase();
        let mut matches: Vec<(PagePath, Entry, Option<&'static str>)> = Vec::new();
        let page_paths: Vec<PagePath> = if status == EntryStatus::Archived {
            snapshot.archive_pages().iter().cloned().collect()
        } else {
            snapshot.pages().keys().cloned().collect()
        };
        for page_path in page_paths {
            if let Some(kind) = kind
                && page_path.kind() != kind
            {
                continue;
            }
            let page = if page_path.is_archive() {
                match self.load_page(&page_path)? {
                    Some(page) => page,
                    None => continue,
                }
            } else {
                match snapshot.page(&page_path) {
                    Some(page) => (**page).clone(),
                    None => continue,
                }
            };
            if page.degraded {
                continue;
            }
            for entry in &page.entries {
                if !entry_matches(entry, status, kind) {
                    continue;
                }
                let found_in = if entry.summary().to_lowercase().contains(&needle) {
                    Some("summary")
                } else if entry.body.to_lowercase().contains(&needle) {
                    Some("body")
                } else {
                    None
                };
                if let Some(found_in) = found_in {
                    matches.push((page_path.clone(), entry.clone(), Some(found_in)));
                }
            }
        }
        matches.sort_by(|left, right| {
            right
                .1
                .date
                .cmp(&left.1.date)
                .then_with(|| right.1.id.number.cmp(&left.1.id.number))
                .then_with(|| left.0.cmp(&right.0))
        });
        let total_matches = matches.len();
        let has_more = total_matches > limit;
        let items: Vec<Value> = matches
            .into_iter()
            .take(limit)
            .map(|(page, entry, found_in)| {
                let mut object = entry_json(&page, &entry);
                if let Some(map) = object.as_object_mut() {
                    map.insert("matched_in".to_owned(), json!(found_in));
                }
                object
            })
            .collect();
        Ok(json!({
            "query": query,
            "status": status.as_str(),
            "items": items,
            "returned": items.len(),
            "limit": limit,
            "has_more": has_more,
        }))
    }

    fn memory_read_history(&self, mut args: Args, ctx: &TaskContext) -> Result<Value, ToolFailure> {
        args.allow(&[
            "thread_id",
            "turn_id",
            "message_id",
            "after_message_id",
            "before_message_id",
            "before",
            "after",
            "char_offset",
            "max_chars",
            "limit",
        ])?;
        let (thread_id, is_current) = match args.opt_str("thread_id")?.as_deref() {
            None | Some("") | Some("current") => (ctx.thread_id.clone(), true),
            Some(text) => {
                let thread_id = parse_thread_id(text)?;
                let is_current = thread_id == ctx.thread_id;
                (thread_id, is_current)
            }
        };
        let turn_id = match args.opt_str("turn_id")? {
            Some(text) => Some(parse_turn_id(&text)?),
            None => None,
        };
        let message_id = match args.opt_str("message_id")? {
            Some(text) => Some(parse_message_id(&text)?),
            None => None,
        };
        let after_message_id = match args.opt_str("after_message_id")? {
            Some(text) => Some(parse_message_id(&text)?),
            None => None,
        };
        let before_message_id = match args.opt_str("before_message_id")? {
            Some(text) => Some(parse_message_id(&text)?),
            None => None,
        };
        let anchor_count = [
            turn_id.is_some(),
            message_id.is_some(),
            after_message_id.is_some(),
            before_message_id.is_some(),
        ]
        .iter()
        .filter(|present| **present)
        .count();
        if anchor_count > 1 {
            return Err(ToolFailure::new(
                "invalid_request",
                "at most one of turn_id, message_id, after_message_id, before_message_id may be given",
            ));
        }
        let before_arg = parse_history_window(args.opt_u64("before")?, "before")?;
        let after_arg = parse_history_window(args.opt_u64("after")?, "after")?;
        let paging_mode = after_message_id.is_some() || before_message_id.is_some();
        if paging_mode && (before_arg.is_some() || after_arg.is_some()) {
            return Err(ToolFailure::new(
                "invalid_request",
                "before/after are only valid with an anchor or the default latest window",
            ));
        }
        let (before, after) = if paging_mode {
            (None, None)
        } else {
            (
                Some(before_arg.unwrap_or(DEFAULT_HISTORY_BEFORE)),
                Some(after_arg.unwrap_or(DEFAULT_HISTORY_AFTER)),
            )
        };
        let char_offset = parse_offset(args.opt_u64("char_offset")?)?;
        let max_chars = match args.opt_u64("max_chars")? {
            Some(value) => {
                if value == 0 || value > MAX_READ_CHARS as u64 {
                    return Err(ToolFailure::new(
                        "invalid_request",
                        "max_chars is out of range",
                    ));
                }
                Some(value as usize)
            }
            None => Some(DEFAULT_READ_CHARS),
        };
        let limit = parse_limit(args.opt_u64("limit")?)?;

        let history = if is_current {
            self.history
                .thread_history(&ctx.bot_id, &thread_id)
                .map_err(map_current_history_error)?
        } else {
            let evidence = self.authorized_history_evidence()?;
            if evidence.is_empty() {
                return Err(history_not_accessible());
            }
            if let Some(message_id) = &message_id
                && !evidence.contains(message_id.as_str())
            {
                return Err(history_not_accessible());
            }
            if let Some(turn_id) = &turn_id
                && !evidence.contains(turn_id.as_str())
            {
                return Err(history_not_accessible());
            }
            let history = self
                .history
                .thread_history(&ctx.bot_id, &thread_id)
                .map_err(map_non_current_history_error)?;
            if !history_links_evidence(&history, &evidence) {
                return Err(history_not_accessible());
            }
            history
        };
        let query = HistoryQuery {
            after_message_id,
            before_message_id,
            message_id,
            turn_id,
            before,
            after,
            char_offset,
            max_chars,
            limit: Some(limit),
        };
        let mut page = filter_history(&history, &query);
        for message in &mut page.messages {
            if message.thread_id != thread_id {
                *message = message.with_thread_id(thread_id.clone());
            }
        }
        let page_value = serde_json::to_value(&page)
            .map_err(|_| ToolFailure::new("unavailable", "history serialization failed"))?;
        let mut object = match page_value {
            Value::Object(object) => object,
            _ => {
                return Err(ToolFailure::new(
                    "unavailable",
                    "history serialization failed",
                ));
            }
        };
        object.insert(
            "thread_id".to_owned(),
            Value::String(thread_id.as_str().to_owned()),
        );
        Ok(Value::Object(object))
    }

    fn authorized_history_evidence(&self) -> Result<BTreeSet<String>, ToolFailure> {
        let snapshot = self.view.snapshot();
        if !snapshot.is_available() {
            return Err(ToolFailure::new(
                "unavailable",
                "memory store is unavailable",
            ));
        }
        let mut evidence = BTreeSet::new();
        for page in snapshot.pages().values() {
            if page.degraded {
                continue;
            }
            for entry in &page.entries {
                if entry.status == EntryStatus::Active {
                    evidence.extend(entry.evidence.iter().cloned());
                }
            }
        }
        Ok(evidence)
    }

    fn load_page(&self, path: &PagePath) -> Result<Option<Page>, ToolFailure> {
        let snapshot = self.view.snapshot();
        if !path.is_archive()
            && let Some(page) = snapshot.page(path)
        {
            return Ok(Some((**page).clone()));
        }
        self.view
            .read_cold_page(path)
            .map_err(|_| ToolFailure::new("unavailable", "memory store is unavailable"))
    }

    fn find_entry(
        &self,
        snapshot: &crate::memory::store::MemoryView,
        id: EntryId,
    ) -> Result<Option<(PagePath, Entry)>, ToolFailure> {
        for (path, page) in snapshot.pages() {
            if page.degraded {
                continue;
            }
            if let Some(entry) = page.entries.iter().find(|entry| entry.id == id) {
                return Ok(Some((path.clone(), entry.clone())));
            }
        }
        for path in snapshot.archive_pages() {
            if let Some(page) = self.load_page(path)? {
                if page.degraded {
                    continue;
                }
                if let Some(entry) = page.entries.iter().find(|entry| entry.id == id) {
                    return Ok(Some((path.clone(), entry.clone())));
                }
            }
        }
        Ok(None)
    }
}

impl ToolSource for MemoryTools {
    fn specs(&self, _ctx: &TaskContext) -> Vec<ToolSpec> {
        Self::specs_all()
    }

    fn start(&self, call: ToolCallRequest, ctx: &TaskContext) -> Result<ToolExecution, ToolError> {
        let name = call.tool_name.as_str();
        if !MEMORY_TOOL_NAMES.contains(&name) {
            return Err(ToolError::new("unknown memory tool").with_code("unknown_tool"));
        }
        if !ctx.tool_policy.allows(&call.tool_name) {
            return Err(ToolError::new("memory tool denied by policy").with_code("forbidden"));
        }
        let input = serde_json::to_value(&call.input).map_err(|_| {
            ToolError::new("tool input is not serializable").with_code("invalid_request")
        })?;
        match self.dispatch(name, &input, ctx) {
            Ok(value) => Ok(ToolExecution::ok(value.to_string()).with_result(json_value(value))),
            Err(failure) => {
                let error_value = json!({
                    "error": failure.code,
                    "message": failure.message,
                });
                Ok(
                    ToolExecution::error(format!("{}: {}", failure.code, failure.message))
                        .with_result(json_value(error_value)),
                )
            }
        }
    }
}

struct ToolFailure {
    code: &'static str,
    message: String,
}

impl ToolFailure {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

struct Args {
    values: Map<String, Value>,
}

impl Args {
    fn new(input: &Value) -> Result<Self, ToolFailure> {
        let Value::Object(map) = input else {
            return Err(ToolFailure::new(
                "invalid_request",
                "arguments must be an object",
            ));
        };
        Ok(Self {
            values: map.clone(),
        })
    }

    fn allow(&mut self, allowed: &[&str]) -> Result<(), ToolFailure> {
        for key in self.values.keys() {
            if !allowed.contains(&key.as_str()) {
                return Err(ToolFailure::new(
                    "invalid_request",
                    format!("unknown argument {key}"),
                ));
            }
        }
        Ok(())
    }

    fn get(&self, key: &str) -> Option<&Value> {
        self.values.get(key)
    }

    fn opt_str(&mut self, key: &str) -> Result<Option<String>, ToolFailure> {
        match self.values.remove(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(text)) => Ok(Some(text)),
            Some(_) => Err(ToolFailure::new(
                "invalid_request",
                format!("argument {key} must be a string"),
            )),
        }
    }

    fn required_str(&mut self, key: &str) -> Result<Option<String>, ToolFailure> {
        self.opt_str(key)
    }

    fn opt_bool(&mut self, key: &str) -> Result<Option<bool>, ToolFailure> {
        match self.values.remove(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Bool(value)) => Ok(Some(value)),
            Some(_) => Err(ToolFailure::new(
                "invalid_request",
                format!("argument {key} must be a boolean"),
            )),
        }
    }

    fn opt_u64(&mut self, key: &str) -> Result<Option<u64>, ToolFailure> {
        match self.values.remove(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Number(number)) => number.as_u64().map(Some).ok_or_else(|| {
                ToolFailure::new(
                    "invalid_request",
                    format!("argument {key} must be a non-negative integer"),
                )
            }),
            Some(_) => Err(ToolFailure::new(
                "invalid_request",
                format!("argument {key} must be a non-negative integer"),
            )),
        }
    }

    fn opt_kind(&mut self, key: &str) -> Result<Option<EntryKind>, ToolFailure> {
        match self.opt_str(key)? {
            None => Ok(None),
            Some(text) => match text.as_str() {
                "rules" => Ok(Some(EntryKind::Rules)),
                "facts" => Ok(Some(EntryKind::Facts)),
                "knowledge" => Ok(Some(EntryKind::Knowledge)),
                _ => Err(ToolFailure::new("invalid_request", "invalid kind filter")),
            },
        }
    }
}

fn parse_limit(value: Option<u64>) -> Result<usize, ToolFailure> {
    match value {
        None => Ok(DEFAULT_LIMIT),
        Some(value) if (1..=MAX_LIMIT as u64).contains(&value) => Ok(value as usize),
        Some(_) => Err(ToolFailure::new(
            "invalid_request",
            format!("limit must be within 1..={MAX_LIMIT}"),
        )),
    }
}

fn parse_offset(value: Option<u64>) -> Result<usize, ToolFailure> {
    match value {
        None => Ok(0),
        Some(value) => usize::try_from(value)
            .map_err(|_| ToolFailure::new("invalid_request", "offset is out of range")),
    }
}

fn parse_history_window(value: Option<u64>, name: &str) -> Result<Option<usize>, ToolFailure> {
    match value {
        None => Ok(None),
        Some(value) if value <= MAX_HISTORY_WINDOW as u64 => Ok(Some(value as usize)),
        Some(_) => Err(ToolFailure::new(
            "invalid_request",
            format!("{name} must be within 0..={MAX_HISTORY_WINDOW}"),
        )),
    }
}

fn history_not_accessible() -> ToolFailure {
    ToolFailure::new("forbidden", "history target is not accessible")
}

fn map_current_history_error(error: HistoryPortError) -> ToolFailure {
    match error {
        HistoryPortError::NotFound => ToolFailure::new("not_found", "history target not found"),
        HistoryPortError::Forbidden => ToolFailure::new("forbidden", "history access denied"),
        HistoryPortError::Unavailable(_) => {
            ToolFailure::new("unavailable", "history is unavailable")
        }
    }
}

fn map_non_current_history_error(error: HistoryPortError) -> ToolFailure {
    match error {
        HistoryPortError::NotFound | HistoryPortError::Forbidden => history_not_accessible(),
        HistoryPortError::Unavailable(_) => {
            ToolFailure::new("unavailable", "history is unavailable")
        }
    }
}

fn history_links_evidence(history: &LogicalHistory, evidence: &BTreeSet<String>) -> bool {
    if history.iter_messages().any(|message| {
        evidence.contains(message.id.as_str())
            && !message
                .content
                .iter()
                .any(|block| matches!(block, agos_domain::ContentBlock::Special(_)))
    }) {
        return true;
    }
    history.iter_events().any(|event| {
        event_turn_id(&event.payload).is_some_and(|turn_id| evidence.contains(turn_id.as_str()))
    })
}

fn event_turn_id(payload: &EventPayload) -> Option<&TurnId> {
    match payload {
        EventPayload::ModelRequested(payload) => Some(&payload.turn_id),
        EventPayload::ModelResponded(payload) => Some(&payload.turn_id),
        EventPayload::ModelFailed(payload) => Some(&payload.turn_id),
        EventPayload::StepCheckpointed(payload) => Some(&payload.turn_id),
        EventPayload::ToolCallStarted(payload) => Some(&payload.turn_id),
        EventPayload::JobStarted(payload) => Some(&payload.turn_id),
        EventPayload::TurnStarted(payload) => Some(&payload.turn_id),
        EventPayload::TurnBlockStarted(payload) => Some(&payload.turn_id),
        EventPayload::TurnTextDelta(payload) => Some(&payload.turn_id),
        EventPayload::TurnCompleted(payload) => Some(&payload.turn_id),
        EventPayload::TurnFailed(payload) => Some(&payload.turn_id),
        _ => None,
    }
}

fn parse_thread_id(text: &str) -> Result<ThreadId, ToolFailure> {
    ThreadId::parse(text).map_err(|_| ToolFailure::new("invalid_request", "invalid thread id"))
}

fn parse_turn_id(text: &str) -> Result<TurnId, ToolFailure> {
    TurnId::parse(text).map_err(|_| ToolFailure::new("invalid_request", "invalid turn id"))
}

fn parse_message_id(text: &str) -> Result<MessageId, ToolFailure> {
    MessageId::parse(text).map_err(|_| ToolFailure::new("invalid_request", "invalid message id"))
}

fn parse_page_path(text: &str) -> Result<PagePath, ToolFailure> {
    PagePath::parse(text)
        .map_err(|_| ToolFailure::new("invalid_request", "invalid logical page ref"))
}

fn entry_matches(entry: &Entry, status: EntryStatus, kind: Option<EntryKind>) -> bool {
    entry.status == status && kind.is_none_or(|kind| entry.id.kind == kind)
}

fn entry_json(page: &PagePath, entry: &Entry) -> Value {
    json!({
        "id": entry.id.to_string(),
        "kind": entry.id.kind.dir_name(),
        "status": entry.status.as_str(),
        "date": entry.date,
        "origin": entry.origin.as_str(),
        "pinned": entry.pinned,
        "summary": entry.summary(),
        "page": page.as_str(),
        "evidence": entry.evidence,
    })
}

fn page_json(
    page_path: &PagePath,
    page: &Page,
    status: EntryStatus,
    kind: Option<EntryKind>,
) -> Value {
    let count = if page.degraded {
        0
    } else {
        page.entries
            .iter()
            .filter(|entry| entry_matches(entry, status, kind))
            .count()
    };
    json!({
        "page": page_path.as_str(),
        "kind": page_path.kind().dir_name(),
        "entries": count,
        "degraded": page.degraded,
    })
}

fn render_entry_text(page: &PagePath, entry: &Entry) -> String {
    let mut text = String::new();
    text.push_str(&format!(
        "[{}] kind={} status={} date={} origin={} pinned={}\n",
        entry.id,
        entry.id.kind.dir_name(),
        entry.status.as_str(),
        entry.date,
        entry.origin.as_str(),
        entry.pinned
    ));
    text.push_str(&format!("page: {}\n", page.as_str()));
    text.push_str(&format!("evidence: {}\n", entry.evidence.join(", ")));
    if let Some(target) = &entry.superseded_by {
        text.push_str(&format!("superseded_by: {target}\n"));
    }
    text.push_str(&format!("summary: {}\n\n{}", entry.summary(), entry.body));
    text
}

fn json_value(value: Value) -> JsonValue {
    serde_json::from_value(value).expect("JSON value converts to domain JsonValue")
}
