//! Render and read-only tool tests.
//!
//! Spec: docs/architecture/memory-retrieval.md
//! Invariants: INV-MEM-5, INV-MEM-11, INV-MEM-18, INV-MEM-19, INV-KER-4.

use super::test_support::*;
use crate::memory::batch::{Batch, BatchActor, EntryDraft, MemoryOp};
use crate::memory::config::MemoryConfig;
use crate::memory::fs as memio;
use crate::memory::model::{EntryId, EntryOrigin, PagePath};
use crate::memory::prompts::{
    COLLECT_PROMPT_VERSION, RECALL_PROMPT_VERSION, TIDY_PROMPT_VERSION, USAGE_PROMPT_VERSION,
};
use crate::memory::render::{RecallItem, RecallResult, render_context};
use crate::memory::store::{BotStore, MemoryView, memory_root_for};
use crate::memory::tools::{
    HistoryPort, HistoryPortError, MEMORY_TOOL_NAMES, MemoryTools, TOOL_MEMORY_LIST,
    TOOL_MEMORY_READ, TOOL_MEMORY_READ_HISTORY, TOOL_MEMORY_SEARCH,
};
use agos_domain::{
    BotId, ContentBlock, DeterministicIdGenerator, EventEnvelope, HistorySegment, IdGenerator,
    JsonValue, LogicalHistory, Message, MessageId, MessageSource, Provenance, RootTurnKey,
    ThreadId, Timestamp, filter_history,
};
use agos_model::{MEMORY_CONTEXT_MARKER, render_special_block};
use agos_thread::{
    Ownership, TaskContext, ToolCallRequest, ToolExecution, ToolName, ToolPolicy, ToolSource,
    Waitability,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

fn context(bot_id: BotId, ids: &DeterministicIdGenerator) -> TaskContext {
    TaskContext {
        bot_id,
        thread_id: ids.next_thread_id(),
        base_priority: 128,
        durability: agos_thread::Durability::Durable,
        ownership: Ownership::SourceSubthread,
        tool_policy: ToolPolicy::All,
        task_tag: None,
        budgets: agos_thread::TaskBudgets::default(),
        origin: agos_domain::ThreadOrigin::User,
    }
}

fn call_request(ids: &DeterministicIdGenerator, name: &str, args: Value) -> ToolCallRequest {
    ToolCallRequest {
        call_id: ids.next_tool_call_id(),
        turn_id: ids.next_turn_id(),
        reply_message_id: ids.next_message_id(),
        provider_call_id: None,
        tool_name: ToolName::from(name),
        input: serde_json::from_value::<JsonValue>(args).expect("json input"),
        idempotency_key: "key".to_owned(),
        attempt: 1,
    }
}

fn invoke(
    tools: &MemoryTools,
    ctx: &TaskContext,
    ids: &DeterministicIdGenerator,
    name: &str,
    args: Value,
) -> Result<ToolExecution, agos_thread::ToolError> {
    tools.start(call_request(ids, name, args), ctx)
}

fn execution_json(execution: &ToolExecution) -> Value {
    serde_json::to_value(execution.result.as_ref().expect("structured result")).expect("json value")
}

fn error_code(execution: &ToolExecution) -> String {
    let value = execution_json(execution);
    value
        .get("error")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned()
}

fn snapshot_tree(root: &std::path::Path) -> BTreeMap<String, Vec<u8>> {
    let mut map = BTreeMap::new();
    for rel in memio::list_files_recursive(root, "").expect("list root") {
        if let Some(bytes) = memio::abs_read(&root.join(&rel)) {
            map.insert(rel, bytes);
        }
    }
    map
}

struct FakeHistoryPort {
    histories: BTreeMap<ThreadId, LogicalHistory>,
    forbidden: BTreeSet<ThreadId>,
    owner: BotId,
}

impl HistoryPort for FakeHistoryPort {
    fn thread_history(
        &self,
        bot_id: &BotId,
        thread_id: &ThreadId,
    ) -> Result<LogicalHistory, HistoryPortError> {
        if bot_id != &self.owner {
            return Err(HistoryPortError::Forbidden);
        }
        if self.forbidden.contains(thread_id) {
            return Err(HistoryPortError::Forbidden);
        }
        self.histories
            .get(thread_id)
            .cloned()
            .ok_or(HistoryPortError::NotFound)
    }
}

fn make_history(
    ids: &DeterministicIdGenerator,
    thread_id: &ThreadId,
    messages: Vec<Message>,
) -> (LogicalHistory, Vec<MessageId>) {
    let message_ids = messages.iter().map(|message| message.id.clone()).collect();
    let seg = HistorySegment::new(
        ids.next_segment_id(),
        thread_id.clone(),
        None,
        Vec::<EventEnvelope>::new(),
        messages,
    );
    (LogicalHistory::from_segment(Arc::new(seg)), message_ids)
}

fn message(
    ids: &DeterministicIdGenerator,
    thread_id: &ThreadId,
    source: MessageSource,
    item_type: Option<agos_domain::ItemType>,
    text: &str,
) -> Message {
    Message::from_parts(
        ids.next_message_id(),
        thread_id.clone(),
        source,
        item_type,
        vec![ContentBlock::text(text, Provenance::User)],
        true,
        "",
        None,
        Timestamp::from_unix_millis(1_700_000_000_000),
    )
}

fn setup_tools_store(fixture: &Fixture) -> (BotStore, BotId, IdGeneratorBox, MemoryTools) {
    let bot_id = fixture.bot_id();
    let history_thread = fixture.thread_id();
    let other_thread = fixture.thread_id();
    let forbidden_thread = fixture.thread_id();
    let unlinked_thread = fixture.thread_id();
    let thread_local = fixture.thread_id();
    let first = message(
        &fixture.ids,
        &history_thread,
        MessageSource::User,
        Some(agos_domain::ItemType::User),
        "hello world",
    );
    let second = message(
        &fixture.ids,
        &history_thread,
        MessageSource::Model,
        None,
        "response text",
    );
    let third = message(
        &fixture.ids,
        &history_thread,
        MessageSource::User,
        Some(agos_domain::ItemType::User),
        "follow up question",
    );
    let first_id = first.id.clone();
    let second_id = second.id.clone();
    let third_id = third.id.clone();
    let (history, message_ids) =
        make_history(&fixture.ids, &history_thread, vec![first, second, third]);
    assert_eq!(message_ids[0], first_id);
    assert_eq!(message_ids[1], second_id);
    let tombstone = message(
        &fixture.ids,
        &other_thread,
        MessageSource::User,
        Some(agos_domain::ItemType::User),
        "tombstoned but readable",
    );
    let tombstone_id = tombstone.id.clone();
    let (tombstone_history, _) = make_history(&fixture.ids, &other_thread, vec![tombstone]);
    let unlinked = message(
        &fixture.ids,
        &unlinked_thread,
        MessageSource::User,
        Some(agos_domain::ItemType::User),
        "unlinked but existing",
    );
    let (unlinked_history, _) = make_history(&fixture.ids, &unlinked_thread, vec![unlinked]);
    let _ = thread_local;
    let evidence = vec![
        first_id.to_string(),
        second_id.to_string(),
        tombstone_id.to_string(),
    ];
    let resolver = Arc::new(AcceptAllResolver);
    let mut store = open_store(fixture, &bot_id, resolver);
    // Rules: R-0001 updated to R-0003, R-0002 archived, R-0004 shard entry.
    store
        .commit(Batch::new(BatchActor::Collector).with_ops(vec![
            MemoryOp::AddEntry {
                target: PagePath::parse("rules.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    evidence.clone(),
                    "Always answer briefly\nKeep responses concise.",
                ),
            },
            MemoryOp::AddEntry {
                target: PagePath::parse("rules.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-02",
                    EntryOrigin::Collect,
                    evidence.clone(),
                    "Archived rule\nShould be forgotten.",
                ),
            },
            MemoryOp::AddEntry {
                target: PagePath::parse("facts.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-02",
                    EntryOrigin::Collect,
                    evidence.clone(),
                    "Older fact\nThe needle is in the older fact body.",
                ),
            },
            MemoryOp::AddEntry {
                target: PagePath::parse("knowledge/topic.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-03",
                    EntryOrigin::Collect,
                    evidence.clone(),
                    "Topic knowledge\nKnowledge body for page ref tests.",
                ),
            },
        ]))
        .expect("seed store");
    store
        .commit(Batch::new(BatchActor::Collector).with_ops(vec![
            MemoryOp::UpdateEntry {
                id: EntryId::parse("R-0001").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-04",
                    EntryOrigin::Collect,
                    evidence.clone(),
                    "Always answer briefly v2\nUpdated rule body needle.",
                ),
            },
            MemoryOp::ArchiveEntry {
                id: EntryId::parse("R-0002").unwrap(),
            },
            MemoryOp::AddEntry {
                target: PagePath::parse("facts.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-05",
                    EntryOrigin::Collect,
                    evidence.clone(),
                    "Newer fact\nAnother needle here.",
                ),
            },
            MemoryOp::AddEntry {
                target: PagePath::parse("facts.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-06",
                    EntryOrigin::Collect,
                    evidence.clone(),
                    "Newest fact\nContains alpha needle in body.",
                ),
            },
        ]))
        .expect("update/archive/add");
    // Journal lines across three days.
    for date in ["2027-01-01", "2027-01-02", "2027-01-03"] {
        let mut line = sample_journal(&fixture.ids, date);
        line.summary = format!("root summary {date}");
        if date == "2027-01-02" {
            line.summary = "beta root summary".to_owned();
        }
        store
            .commit(Batch::new(BatchActor::Collector).with_journal(line))
            .expect("journal commit");
    }
    let mut histories = BTreeMap::new();
    histories.insert(history_thread.clone(), history);
    histories.insert(other_thread.clone(), tombstone_history);
    histories.insert(unlinked_thread.clone(), unlinked_history);
    let mut forbidden = BTreeSet::new();
    forbidden.insert(forbidden_thread.clone());
    let history_port = FakeHistoryPort {
        histories,
        forbidden,
        owner: bot_id.clone(),
    };
    let tools = MemoryTools::new(bot_id.clone(), store.view_handle(), Arc::new(history_port));
    let ids = IdGeneratorBox {
        ids_gen: fixture.ids.clone(),
        history_thread,
        other_thread,
        forbidden_thread,
        unlinked_thread,
        first_id,
        second_id,
        third_id,
        tombstone_id,
    };
    (store, bot_id, ids, tools)
}

struct IdGeneratorBox {
    ids_gen: DeterministicIdGenerator,
    history_thread: ThreadId,
    other_thread: ThreadId,
    forbidden_thread: ThreadId,
    unlinked_thread: ThreadId,
    first_id: MessageId,
    second_id: MessageId,
    third_id: MessageId,
    tombstone_id: MessageId,
}

impl IdGeneratorBox {
    fn next(&self) -> DeterministicIdGenerator {
        self.ids_gen.clone()
    }
}

#[test]
fn tool_surface_is_read_only_and_policy_authorizes_dispatch_inv_mem_19() {
    // INV-MEM-19: exactly four read-only NonWaitable tools, no write tools.
    // INV-KER-4: specs and dispatch use the same policy filter.
    let fixture = Fixture::new("tools-surface");
    let (_store, bot_id, ids, tools) = setup_tools_store(&fixture);
    let mut ctx = context(bot_id.clone(), &fixture.ids);
    let specs = tools.specs(&ctx);
    let names: BTreeSet<String> = specs
        .iter()
        .map(|spec| spec.name.as_str().to_owned())
        .collect();
    let expected: BTreeSet<String> = MEMORY_TOOL_NAMES
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    assert_eq!(names, expected);
    assert_eq!(specs.len(), 4);
    for spec in &specs {
        assert_eq!(spec.waitability, Waitability::NonWaitable);
        assert!(!spec.name.as_str().contains("write"));
        assert!(!spec.name.as_str().contains("add"));
        assert!(!spec.name.as_str().contains("delete"));
    }
    // Unknown/write tool names are rejected at dispatch.
    assert!(invoke(&tools, &ctx, &ids.next(), "memory_write", json!({})).is_err());

    // Visible specs are never filtered by ToolPolicy; policy only blocks
    // dispatch authorization.
    let mut allowed = BTreeSet::new();
    allowed.insert(ToolName::from(TOOL_MEMORY_LIST));
    ctx.tool_policy = ToolPolicy::Allow(allowed);
    assert_eq!(tools.specs(&ctx).len(), 4);
    assert!(
        invoke(
            &tools,
            &ctx,
            &ids.next(),
            TOOL_MEMORY_SEARCH,
            json!({"query": "needle"})
        )
        .is_err()
    );
    assert!(invoke(&tools, &ctx, &ids.next(), TOOL_MEMORY_LIST, json!({})).is_ok());
    ctx.tool_policy = ToolPolicy::None;
    assert_eq!(tools.specs(&ctx).len(), 4);
    assert!(invoke(&tools, &ctx, &ids.next(), TOOL_MEMORY_LIST, json!({})).is_err());
}

#[test]
fn list_pagination_status_and_no_path_leak_inv_mem_19_5() {
    // INV-MEM-19 / INV-MEM-5: pagination, status filters, logical refs only.
    let fixture = Fixture::new("tools-list");
    let (_store, bot_id, ids, tools) = setup_tools_store(&fixture);
    let ctx = context(bot_id, &fixture.ids);
    let exec = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_LIST,
        json!({"kind": "facts", "status": "active", "limit": 2, "offset": 0}),
    )
    .expect("list call")
    .to_owned();
    assert!(!exec.is_error);
    let value = execution_json(&exec);
    assert_eq!(value["items"].as_array().unwrap().len(), 2);
    assert_eq!(value["has_more"], json!(true));
    assert_eq!(value["next_offset"], json!(2));
    assert_eq!(value["returned"], json!(2));
    assert!(value.get("total").is_none());
    let home_text = fixture.home.path().to_string_lossy().into_owned();
    assert!(!exec.content.contains(&home_text));
    assert!(!value.to_string().contains(&home_text));

    let next = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_LIST,
        json!({"kind": "facts", "status": "active", "limit": 2, "offset": 2}),
    )
    .expect("list next")
    .to_owned();
    let value_next = execution_json(&next);
    assert_eq!(value_next["items"].as_array().unwrap().len(), 1);
    assert_eq!(value_next["has_more"], json!(false));
    assert_eq!(value_next["next_offset"], Value::Null);

    // Superseded and archived statuses use active vs cold archive pages.
    let superseded = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_LIST,
        json!({"status": "superseded", "limit": 10}),
    )
    .expect("superseded")
    .to_owned();
    let sup_value = execution_json(&superseded);
    assert!(
        sup_value["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["id"] == "R-0001" && item["status"] == "superseded")
    );
    let archived = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_LIST,
        json!({"status": "archived", "limit": 10}),
    )
    .expect("archived")
    .to_owned();
    let archived_value = execution_json(&archived);
    assert!(
        archived_value["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["id"] == "R-0002" && item["page"] == "archive/rules/2027-01-02.md")
    );

    // include_pages returns generated logical page catalog.
    let with_pages = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_LIST,
        json!({"kind": "facts", "status": "active", "include_pages": true, "limit": 10}),
    )
    .expect("list pages")
    .to_owned();
    let pages_value = execution_json(&with_pages);
    assert!(
        pages_value["pages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|page| page["page"] == "facts.md")
    );
    assert!(!pages_value.to_string().contains(&home_text));

    // Page ref filter and invalid argument errors.
    let page_list = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_LIST,
        json!({"page": "knowledge/topic.md", "limit": 10}),
    )
    .expect("page filter")
    .to_owned();
    let page_value = execution_json(&page_list);
    assert_eq!(page_value["items"].as_array().unwrap().len(), 1);
    assert_eq!(page_value["items"][0]["page"], "knowledge/topic.md");

    let bad_limit = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_LIST,
        json!({"limit": 0}),
    )
    .expect("bad limit")
    .to_owned();
    assert!(bad_limit.is_error);
    assert_eq!(error_code(&bad_limit), "invalid_request");
    let unknown_arg = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_LIST,
        json!({"bogus": 1}),
    )
    .expect("unknown arg")
    .to_owned();
    assert!(unknown_arg.is_error);
    assert_eq!(error_code(&unknown_arg), "invalid_request");
    let invalid_page = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_LIST,
        json!({"page": "../outside.md"}),
    )
    .expect("invalid page")
    .to_owned();
    assert!(invalid_page.is_error);
    assert_eq!(error_code(&invalid_page), "invalid_request");
}

#[test]
fn read_char_pagination_refs_and_archive_inv_mem_19() {
    // INV-MEM-19: character pagination over entry/page refs without path leakage.
    let fixture = Fixture::new("tools-read");
    let (_store, bot_id, ids, tools) = setup_tools_store(&fixture);
    let ctx = context(bot_id, &fixture.ids);
    let exec = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ,
        json!({"refs": ["F-0002", "page:knowledge/topic.md"], "max_chars": 15, "offset": 0}),
    )
    .expect("read")
    .to_owned();
    assert!(!exec.is_error);
    let value = execution_json(&exec);
    assert_eq!(value["items"].as_array().unwrap().len(), 2);
    assert_eq!(value["items"][0]["type"], "entry");
    assert_eq!(value["items"][0]["id"], Value::Null);
    assert_eq!(value["items"][0]["ref"], "F-0002");
    assert_eq!(value["items"][1]["type"], "page");
    assert_eq!(value["items"][1]["page"], "knowledge/topic.md");
    assert_eq!(value["char_offset"], json!(0));
    assert_eq!(value["next_char_offset"], json!(15));
    let window0 = value["text"].as_str().unwrap().to_owned();
    assert_eq!(window0.chars().count(), 15);
    assert!(
        !exec
            .content
            .contains(&fixture.home.path().to_string_lossy().into_owned())
    );

    let second = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ,
        json!({"refs": ["F-0002", "page:knowledge/topic.md"], "max_chars": 20000, "offset": 15}),
    )
    .expect("read second")
    .to_owned();
    let value2 = execution_json(&second);
    let total = value2["total_chars"].as_u64().unwrap() as usize;
    let window1 = value2["text"].as_str().unwrap().to_owned();
    assert_eq!(window0.chars().count() + window1.chars().count(), total);
    assert_eq!(value2["next_char_offset"], Value::Null);
    assert!(value2["text"].as_str().unwrap().contains("Topic knowledge"));
    // Reading an archived entry by explicit id works.
    let archived = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ,
        json!({"refs": ["R-0002"], "max_chars": 10000, "offset": 0}),
    )
    .expect("read archived")
    .to_owned();
    assert!(!archived.is_error);
    assert!(archived.content.contains("Archived rule"));
    assert!(archived.content.contains("archived"));

    // Invalid/missing refs and bad pagination are tool-level errors.
    let missing = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ,
        json!({"refs": ["R-9999"], "max_chars": 100, "offset": 0}),
    )
    .expect("missing")
    .to_owned();
    assert!(missing.is_error);
    assert_eq!(error_code(&missing), "not_found");
    let invalid = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ,
        json!({"refs": ["../etc/passwd"]}),
    )
    .expect("invalid ref")
    .to_owned();
    assert!(invalid.is_error);
    assert_eq!(error_code(&invalid), "invalid_request");
    let too_many_refs: Vec<String> = (0..17).map(|index| format!("F-{index:04}")).collect();
    let too_many = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ,
        json!({"refs": too_many_refs}),
    )
    .expect("too many")
    .to_owned();
    assert!(too_many.is_error);
    assert_eq!(error_code(&too_many), "invalid_request");
    let bad_chars = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ,
        json!({"refs": ["F-0002"], "max_chars": 0}),
    )
    .expect("bad chars")
    .to_owned();
    assert!(bad_chars.is_error);
    assert_eq!(error_code(&bad_chars), "invalid_request");
}

#[test]
fn search_active_fulltext_status_and_limit_inv_mem_19() {
    // INV-MEM-19: case-insensitive substring search with status/kind/limit and no total.
    let fixture = Fixture::new("tools-search");
    let (_store, bot_id, ids, tools) = setup_tools_store(&fixture);
    let ctx = context(bot_id, &fixture.ids);
    let exec = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_SEARCH,
        json!({"query": "NEEDLE", "limit": 10}),
    )
    .expect("search")
    .to_owned();
    assert!(!exec.is_error);
    let value = execution_json(&exec);
    let items = value["items"].as_array().unwrap();
    assert_eq!(items.len(), 4);
    assert!(items.iter().all(|item| item["status"] == "active"));
    assert!(value.get("total").is_none());
    assert_eq!(value["has_more"], json!(false));
    assert!(
        !exec
            .content
            .contains(&fixture.home.path().to_string_lossy().into_owned())
    );

    // Default status excludes superseded and archived entries.
    let limited = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_SEARCH,
        json!({"query": "needle", "limit": 2}),
    )
    .expect("limited")
    .to_owned();
    let limited_value = execution_json(&limited);
    assert_eq!(limited_value["items"].as_array().unwrap().len(), 2);
    assert_eq!(limited_value["has_more"], json!(true));
    assert_eq!(limited_value["returned"], json!(2));

    let superseded = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_SEARCH,
        json!({"query": "concise", "status": "superseded"}),
    )
    .expect("superseded")
    .to_owned();
    let sup_value = execution_json(&superseded);
    assert_eq!(sup_value["items"].as_array().unwrap().len(), 1);
    assert_eq!(sup_value["items"][0]["id"], "R-0001");
    let archived = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_SEARCH,
        json!({"query": "forgotten", "status": "archived"}),
    )
    .expect("archived")
    .to_owned();
    let archived_value = execution_json(&archived);
    assert_eq!(archived_value["items"].as_array().unwrap().len(), 1);
    assert_eq!(archived_value["items"][0]["id"], "R-0002");

    let wrong_kind = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_SEARCH,
        json!({"query": "older fact", "kind": "rules"}),
    )
    .expect("wrong kind")
    .to_owned();
    assert_eq!(
        execution_json(&wrong_kind)["items"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    let empty_query = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_SEARCH,
        json!({"query": ""}),
    )
    .expect("empty query")
    .to_owned();
    assert!(empty_query.is_error);
    assert_eq!(error_code(&empty_query), "invalid_request");
}

#[test]
fn read_history_window_paging_and_char_window_inv_mem_19_5() {
    // INV-MEM-19 / INV-MEM-5: around-anchor context windows, forward/backward
    // paging flags, full message entries with character text windows, and
    // source authorization by active-entry evidence.
    let fixture = Fixture::new("tools-history");
    let (store, bot_id, ids, tools) = setup_tools_store(&fixture);
    let ctx = context(bot_id.clone(), &fixture.ids);

    // Anchor at the first authorized message with a wide window returns the
    // whole thread in logical order without truncating entries.
    let windowed = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ_HISTORY,
        json!({
            "thread_id": ids.history_thread.as_str(),
            "message_id": ids.first_id.as_str(),
            "before": 5,
            "after": 5,
            "limit": 10
        }),
    )
    .expect("window")
    .to_owned();
    assert!(!windowed.is_error, "{}", windowed.content);
    let value = execution_json(&windowed);
    assert_eq!(value["thread_id"], ids.history_thread.as_str());
    assert_eq!(value["messages"].as_array().unwrap().len(), 3);
    assert_eq!(value["messages"][0]["id"], ids.first_id.as_str());
    assert_eq!(value["messages"][2]["id"], ids.third_id.as_str());
    assert_eq!(value["has_more_before"], json!(false));
    assert_eq!(value["has_more_after"], json!(false));
    assert_eq!(value["has_more"], json!(false));
    assert!(value["prev_before_message_id"].is_null());
    assert!(value["next_after_message_id"].is_null());
    assert!(
        value["text"]
            .as_str()
            .unwrap()
            .contains("follow up question")
    );

    // Anchor in the middle: before/after counts and boundary flags.
    let middle = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ_HISTORY,
        json!({
            "thread_id": ids.history_thread.as_str(),
            "message_id": ids.second_id.as_str(),
            "before": 0,
            "after": 1
        }),
    )
    .expect("middle")
    .to_owned();
    let middle_value = execution_json(&middle);
    assert_eq!(middle_value["messages"].as_array().unwrap().len(), 2);
    assert_eq!(middle_value["messages"][0]["id"], ids.second_id.as_str());
    assert_eq!(middle_value["messages"][1]["id"], ids.third_id.as_str());
    assert_eq!(middle_value["has_more_before"], json!(true));
    assert_eq!(middle_value["has_more_after"], json!(false));
    assert_eq!(
        middle_value["prev_before_message_id"],
        ids.second_id.as_str()
    );

    // Default (no anchor, no thread_id) uses the caller's current thread; for
    // a non-current authorized thread it returns the latest window.
    let latest = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ_HISTORY,
        json!({"thread_id": ids.history_thread.as_str(), "before": 1, "after": 2}),
    )
    .expect("latest")
    .to_owned();
    let latest_value = execution_json(&latest);
    assert_eq!(latest_value["messages"].as_array().unwrap().len(), 2);
    assert_eq!(latest_value["messages"][0]["id"], ids.second_id.as_str());
    assert_eq!(latest_value["messages"][1]["id"], ids.third_id.as_str());
    assert_eq!(latest_value["has_more_before"], json!(true));
    assert_eq!(latest_value["has_more_after"], json!(false));
    assert_eq!(
        latest_value["prev_before_message_id"],
        ids.second_id.as_str()
    );

    // Forward paging via after_message_id and backward paging via before_message_id.
    let forward = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ_HISTORY,
        json!({
            "thread_id": ids.history_thread.as_str(),
            "after_message_id": ids.first_id.as_str(),
            "limit": 1
        }),
    )
    .expect("forward")
    .to_owned();
    let forward_value = execution_json(&forward);
    assert_eq!(forward_value["messages"].as_array().unwrap().len(), 1);
    assert_eq!(forward_value["messages"][0]["id"], ids.second_id.as_str());
    assert_eq!(forward_value["has_more_before"], json!(true));
    assert_eq!(forward_value["has_more_after"], json!(true));
    assert_eq!(
        forward_value["next_after_message_id"],
        ids.second_id.as_str()
    );

    let backward = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ_HISTORY,
        json!({
            "thread_id": ids.history_thread.as_str(),
            "before_message_id": ids.third_id.as_str(),
            "limit": 1
        }),
    )
    .expect("backward")
    .to_owned();
    let backward_value = execution_json(&backward);
    assert_eq!(backward_value["messages"].as_array().unwrap().len(), 1);
    assert_eq!(backward_value["messages"][0]["id"], ids.second_id.as_str());
    assert_eq!(backward_value["has_more_before"], json!(true));
    assert_eq!(backward_value["has_more_after"], json!(true));
    assert_eq!(
        backward_value["prev_before_message_id"],
        ids.second_id.as_str()
    );
    assert_eq!(
        backward_value["next_after_message_id"],
        ids.second_id.as_str()
    );
    let first_back = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ_HISTORY,
        json!({
            "thread_id": ids.history_thread.as_str(),
            "before_message_id": ids.second_id.as_str(),
            "limit": 1
        }),
    )
    .expect("first back")
    .to_owned();
    let first_back_value = execution_json(&first_back);
    assert_eq!(first_back_value["messages"][0]["id"], ids.first_id.as_str());
    assert_eq!(first_back_value["has_more_before"], json!(false));
    assert!(first_back_value["prev_before_message_id"].is_null());

    // Character window keeps full message entries and paginates text.
    let windowed_chars = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ_HISTORY,
        json!({
            "thread_id": ids.history_thread.as_str(),
            "message_id": ids.first_id.as_str(),
            "before": 0,
            "after": 2,
            "char_offset": 1,
            "max_chars": 4
        }),
    )
    .expect("char window")
    .to_owned();
    let chars_value = execution_json(&windowed_chars);
    assert_eq!(chars_value["messages"].as_array().unwrap().len(), 3);
    assert_eq!(chars_value["char_offset"], json!(1));
    assert_eq!(chars_value["text"].as_str().unwrap().chars().count(), 4);
    assert!(chars_value["next_char_offset"].is_number());
    assert!(chars_value["total_chars"].as_u64().unwrap() > 4);

    // Single-message tombstoned thread remains readable when linked by evidence.
    let tombstone = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ_HISTORY,
        json!({"thread_id": ids.other_thread.as_str()}),
    )
    .expect("tombstone")
    .to_owned();
    assert!(!tombstone.is_error, "{}", tombstone.content);
    let tombstone_value = execution_json(&tombstone);
    assert_eq!(tombstone_value["messages"].as_array().unwrap().len(), 1);
    assert!(tombstone.content.contains("tombstoned but readable"));
    assert_eq!(tombstone_value["has_more_before"], json!(false));
    assert_eq!(tombstone_value["has_more_after"], json!(false));

    // Cross-bot caller context is rejected before touching memory.
    let other_bot = fixture.bot_id();
    let other_ctx = context(other_bot, &fixture.ids);
    let cross = invoke(&tools, &other_ctx, &ids.next(), TOOL_MEMORY_LIST, json!({}))
        .expect("cross bot")
        .to_owned();
    assert!(cross.is_error);
    assert_eq!(error_code(&cross), "cross_bot");
    let cross_history = invoke(
        &tools,
        &other_ctx,
        &ids.next(),
        TOOL_MEMORY_READ_HISTORY,
        json!({"thread_id": ids.history_thread.as_str()}),
    )
    .expect("cross history")
    .to_owned();
    assert!(cross_history.is_error);
    assert_eq!(error_code(&cross_history), "cross_bot");

    // Unauthorized or missing non-current targets return the exact same generic
    // error without leaking whether the thread/message exists.
    let unlinked = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ_HISTORY,
        json!({"thread_id": ids.unlinked_thread.as_str()}),
    )
    .expect("unlinked")
    .to_owned();
    assert!(unlinked.is_error);
    assert_eq!(error_code(&unlinked), "forbidden");
    let unlinked_value = execution_json(&unlinked);
    assert_eq!(
        unlinked_value["message"],
        "history target is not accessible"
    );
    assert!(!unlinked.content.contains("unlinked but existing"));
    let forbidden = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ_HISTORY,
        json!({"thread_id": ids.forbidden_thread.as_str()}),
    )
    .expect("forbidden")
    .to_owned();
    assert!(forbidden.is_error);
    assert_eq!(execution_json(&forbidden), unlinked_value);
    let missing_thread = fixture.thread_id();
    let missing = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ_HISTORY,
        json!({"thread_id": missing_thread.as_str()}),
    )
    .expect("missing thread")
    .to_owned();
    assert!(missing.is_error);
    assert_eq!(execution_json(&missing), unlinked_value);

    // An anchor message on an authorized thread must itself be an evidence ref.
    let unlinked_anchor = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ_HISTORY,
        json!({
            "thread_id": ids.history_thread.as_str(),
            "message_id": ids.third_id.as_str()
        }),
    )
    .expect("unlinked anchor")
    .to_owned();
    assert!(unlinked_anchor.is_error);
    assert_eq!(execution_json(&unlinked_anchor), unlinked_value);

    let bad_id = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ_HISTORY,
        json!({"thread_id": "../escape"}),
    )
    .expect("bad id")
    .to_owned();
    assert!(bad_id.is_error);
    assert_eq!(error_code(&bad_id), "invalid_request");
    let conflicting = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ_HISTORY,
        json!({
            "thread_id": ids.history_thread.as_str(),
            "message_id": ids.first_id.as_str(),
            "after_message_id": ids.first_id.as_str()
        }),
    )
    .expect("conflicting anchors")
    .to_owned();
    assert!(conflicting.is_error);
    assert_eq!(error_code(&conflicting), "invalid_request");
    let invalid_window = invoke(
        &tools,
        &ctx,
        &ids.next(),
        TOOL_MEMORY_READ_HISTORY,
        json!({"thread_id": ids.history_thread.as_str(), "before": 21}),
    )
    .expect("invalid window")
    .to_owned();
    assert!(invalid_window.is_error);
    assert_eq!(error_code(&invalid_window), "invalid_request");
    drop(store);
}

#[test]
fn read_history_current_thread_cross_segment_and_turn_anchor_inv_mem_19() {
    // INV-MEM-19: current-thread reads need no evidence refs; windows cross
    // segment boundaries, turn anchors resolve to a message span with context,
    // and omitted/current thread_id uses the caller's thread.
    let fixture = Fixture::new("tools-history-current");
    let bot_id = fixture.bot_id();
    let ids_gen = fixture.ids.clone();
    let thread_id = fixture.thread_id();
    let other_thread = fixture.thread_id();
    let current_ctx = context(bot_id.clone(), &fixture.ids);
    let current_thread = current_ctx.thread_id.clone();
    let parent_thread = fixture.thread_id();

    let m0 = message(
        &ids_gen,
        &parent_thread,
        MessageSource::User,
        Some(agos_domain::ItemType::User),
        "m0",
    );
    let m1 = message(&ids_gen, &current_thread, MessageSource::Model, None, "m1");
    let m2 = message(
        &ids_gen,
        &current_thread,
        MessageSource::User,
        Some(agos_domain::ItemType::User),
        "m2",
    );
    let m3 = message(&ids_gen, &current_thread, MessageSource::Model, None, "m3");
    let turn_id = ids_gen.next_turn_id();
    let root_event = EventEnvelope::for_thread(
        bot_id.clone(),
        current_thread.clone(),
        Timestamp::from_unix_millis(1_700_000_000_000),
        agos_domain::EventPayload::ModelRequested(agos_domain::ModelRequestedPayload {
            turn_id: turn_id.clone(),
            trigger_message_id: m1.id.clone(),
            reply_message_id: m2.id.clone(),
            message_ids: vec![],
        }),
    );
    let root = Arc::new(HistorySegment::new(
        ids_gen.next_segment_id(),
        current_thread.clone(),
        None,
        vec![root_event],
        vec![m0.clone(), m1.clone()],
    ));
    let child = HistorySegment::append_child(
        &root,
        ids_gen.next_segment_id(),
        current_thread.clone(),
        Vec::<EventEnvelope>::new(),
        vec![m2.clone(), m3.clone()],
    );
    let history = LogicalHistory::from_segment(child);
    let mut histories = BTreeMap::new();
    histories.insert(current_thread.clone(), history);
    let history_port = FakeHistoryPort {
        histories,
        forbidden: BTreeSet::new(),
        owner: bot_id.clone(),
    };
    // Empty memory view: no active-entry evidence exists at all.
    let store = open_store(&fixture, &bot_id, Arc::new(AcceptAllResolver));
    let tools = MemoryTools::new(bot_id.clone(), store.view_handle(), Arc::new(history_port));
    let mut ctx = current_ctx;
    let _ = (thread_id, other_thread);

    // Default: latest window (anchor=latest, before=2, after=2) over segments.
    let default_latest = invoke(&tools, &ctx, &ids_gen, TOOL_MEMORY_READ_HISTORY, json!({}))
        .expect("default latest")
        .to_owned();
    let latest_value = execution_json(&default_latest);
    assert_eq!(latest_value["thread_id"], current_thread.as_str());
    assert_eq!(latest_value["messages"].as_array().unwrap().len(), 3);
    assert_eq!(latest_value["messages"][0]["id"], m1.id.as_str());
    assert_eq!(latest_value["messages"][2]["id"], m3.id.as_str());
    for message in latest_value["messages"].as_array().unwrap() {
        assert_eq!(message["thread_id"], current_thread.as_str());
    }
    assert_eq!(latest_value["has_more_before"], json!(true));
    assert_eq!(latest_value["has_more_after"], json!(false));

    // Explicit current shorthand works too.
    let shorthand = invoke(
        &tools,
        &ctx,
        &ids_gen,
        TOOL_MEMORY_READ_HISTORY,
        json!({"thread_id": "current", "before": 0, "after": 0}),
    )
    .expect("shorthand")
    .to_owned();
    let shorthand_value = execution_json(&shorthand);
    assert_eq!(shorthand_value["messages"].as_array().unwrap().len(), 1);
    assert_eq!(shorthand_value["messages"][0]["id"], m3.id.as_str());

    // Window around m1 crosses the segment boundary (m0 in root, m1 root, m2 child).
    let cross_segment = invoke(
        &tools,
        &ctx,
        &ids_gen,
        TOOL_MEMORY_READ_HISTORY,
        json!({
            "message_id": m1.id.as_str(),
            "before": 1,
            "after": 1
        }),
    )
    .expect("cross segment")
    .to_owned();
    let cross_value = execution_json(&cross_segment);
    assert_eq!(cross_value["messages"].as_array().unwrap().len(), 3);
    assert_eq!(cross_value["messages"][0]["id"], m0.id.as_str());
    assert_eq!(cross_value["messages"][1]["id"], m1.id.as_str());
    assert_eq!(cross_value["messages"][2]["id"], m2.id.as_str());
    assert_eq!(cross_value["has_more_after"], json!(true));
    assert_eq!(cross_value["next_after_message_id"], m2.id.as_str());

    // Turn anchor resolves to the turn span (m1..m2) and includes context across turns.
    let turn_window = invoke(
        &tools,
        &ctx,
        &ids_gen,
        TOOL_MEMORY_READ_HISTORY,
        json!({
            "turn_id": turn_id.as_str(),
            "before": 1,
            "after": 0
        }),
    )
    .expect("turn window")
    .to_owned();
    let turn_value = execution_json(&turn_window);
    assert_eq!(turn_value["messages"].as_array().unwrap().len(), 3);
    assert_eq!(turn_value["messages"][0]["id"], m0.id.as_str());
    assert_eq!(turn_value["messages"][1]["id"], m1.id.as_str());
    assert_eq!(turn_value["messages"][2]["id"], m2.id.as_str());
    assert_eq!(turn_value["has_more_after"], json!(true));

    // Tool policy denial still applies to the new tool surface.
    ctx.tool_policy = ToolPolicy::None;
    assert!(invoke(&tools, &ctx, &ids_gen, TOOL_MEMORY_READ_HISTORY, json!({})).is_err());
}

#[test]
fn render_order_budget_determinism_and_no_canonical_write_inv_mem_18() {
    // INV-MEM-18: single fenced block, deterministic ordering, full-body
    // injection without truncation, no canonical writes, degraded pages filtered.
    let fixture2 = Fixture::new("render-order-direct");
    let bot2 = fixture2.bot_id();
    let msg2 = fixture2.msg_id();
    let resolver2 = Arc::new(AcceptAllResolver);
    let mut store2 = open_store(&fixture2, &bot2, resolver2);
    let root2 = memory_root_for(fixture2.home.path(), &bot2);
    store2
        .commit(Batch::new(BatchActor::Collector).with_ops(vec![
            MemoryOp::AddEntry {
                target: PagePath::parse("rules.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![msg2.clone()],
                    "Rule alpha\nbody",
                ),
            },
            MemoryOp::AddEntry {
                target: PagePath::parse("facts.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-02",
                    EntryOrigin::Collect,
                    vec![msg2.clone()],
                    "Fact older\nbody",
                ),
            },
            MemoryOp::AddEntry {
                target: PagePath::parse("facts.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-05",
                    EntryOrigin::Collect,
                    vec![msg2.clone()],
                    "Fact newer\nbody",
                ),
            },
            MemoryOp::AddEntry {
                target: PagePath::parse("knowledge.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-03",
                    EntryOrigin::Collect,
                    vec![msg2.clone()],
                    "Knowledge item\nbody",
                ),
            },
        ]))
        .expect("seed render store");
    let view = store2.view();
    let before_files = snapshot_tree(&root2);
    let recall = RecallResult::new(
        RootTurnKey {
            thread_id: fixture2.thread_id(),
            trigger_message_id: fixture2.ids.next_message_id(),
        },
        vec![
            RecallItem::new("R-0001", "directly relevant\nline two"),
            RecallItem::new("F-0001", "superseded? no active older"),
            RecallItem::new("R-9999", "invalid ref filtered"),
            RecallItem::new("R-0001", "duplicate filtered"),
        ],
    );
    let config = MemoryConfig::default();
    let rendered = render_context(&view, &config, "2027-01-05", Some(&recall)).expect("render");
    let rendered_again =
        render_context(&view, &config, "2027-01-05", Some(&recall)).expect("render again");
    assert_eq!(rendered, rendered_again);
    assert_eq!(snapshot_tree(&root2), before_files);
    assert!(!rendered.contains(&fixture2.home.path().to_string_lossy().into_owned()));
    assert!(!rendered.contains("<memory_usage>"));
    assert!(!rendered.contains(MEMORY_CONTEXT_MARKER));
    let positions = [
        rendered.find("<memory_rules>").unwrap(),
        rendered.find("<agos_recalled_memories>").unwrap(),
        rendered.find("<memory_index>").unwrap(),
    ];
    assert!(
        positions.windows(2).all(|pair| pair[0] < pair[1]),
        "{positions:?}"
    );
    assert!(rendered.contains("## R-0001 [rules.md active 2027-01-01 collect pinned=false]"));
    assert!(rendered.contains("Rule alpha\nbody"));
    assert!(rendered.contains("- [R-0001] directly relevant line two"));
    assert!(!rendered.contains("R-9999"));
    assert_eq!(
        rendered.matches("R-0001").count(),
        2,
        "full entry header + recalled hint"
    );
    let index_section = rendered
        .split("<memory_index>")
        .nth(1)
        .expect("index section");
    let newer_pos = index_section.find("Fact newer").unwrap();
    let older_pos = index_section.find("Fact older").unwrap();
    assert!(newer_pos < older_pos, "facts index newest first");
    assert!(rendered.contains("## K-0001 [knowledge.md active 2027-01-03 collect pinned=false]"));
    assert!(rendered.contains("Knowledge item\nbody"));

    // Empty store renders None; unavailable view renders None.
    let fixture_empty = Fixture::new("render-empty");
    let bot_empty = fixture_empty.bot_id();
    let store_empty = open_store(&fixture_empty, &bot_empty, Arc::new(AcceptAllResolver));
    assert!(render_context(&store_empty.view(), &config, "2027-01-01", None).is_none());
    let unavailable = MemoryView::unavailable(bot_empty);
    assert!(render_context(&unavailable, &config, "2027-01-01", None).is_none());

    // Degraded page entries are skipped from rendering.
    drop(store2);
    memio::abs_write(
        &root2.join("facts.md"),
        format!(
            "# Facts\n\n## F-0001\nstatus: broken\ndate: 2027-01-01\norigin: collect\nevidence: {msg2}\npinned: false\n\nBroken fact\nbody\n"
        )
        .as_bytes(),
    );
    let store2 = open_store(&fixture2, &bot2, Arc::new(AcceptAllResolver));
    let rendered_degraded =
        render_context(&store2.view(), &config, "2027-01-05", None).expect("render degraded");
    assert!(!rendered_degraded.contains("Broken fact"));
    assert!(rendered_degraded.contains("Rule alpha"));

    // No truncation: all active entries stay injected even if reserved budget
    // fields are non-zero on an unvalidated config object.
    let tiny = MemoryConfig {
        inject_max_lines: 1,
        inject_max_line_chars: 1,
        ..MemoryConfig::default()
    };
    let fixture3 = Fixture::new("render-tiny");
    let bot3 = fixture3.bot_id();
    let msg3 = fixture3.msg_id();
    let mut store3 = open_store(&fixture3, &bot3, Arc::new(AcceptAllResolver));
    store3
        .commit(Batch::new(BatchActor::Collector).with_ops(vec![
            MemoryOp::AddEntry {
                target: PagePath::parse("rules.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![msg3.clone()],
                    "Rule one\nbody",
                ),
            },
            MemoryOp::AddEntry {
                target: PagePath::parse("rules.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![msg3.clone()],
                    "Rule two\nbody",
                ),
            },
            MemoryOp::AddEntry {
                target: PagePath::parse("facts.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![msg3.clone()],
                    "Fact one\nbody",
                ),
            },
        ]))
        .expect("tiny seed");
    let recall3 = RecallResult::new(
        RootTurnKey {
            thread_id: fixture3.thread_id(),
            trigger_message_id: fixture3.ids.next_message_id(),
        },
        vec![RecallItem::new("R-0002", "relevant")],
    );
    let tiny_rendered =
        render_context(&store3.view(), &tiny, "2027-01-01", Some(&recall3)).expect("tiny");
    assert!(tiny_rendered.contains("## R-0001"));
    assert!(tiny_rendered.contains("## R-0002"));
    assert!(tiny_rendered.contains("## F-0001"));
    assert!(tiny_rendered.contains("- [R-0002] relevant"));
    assert_eq!(
        tiny_rendered
            .lines()
            .filter(|line| line.starts_with("<memory_") && line.ends_with('>'))
            .count(),
        2,
        "only rules/index memory sections may appear (usage is a static system section)"
    );
}

#[test]
fn render_sharded_sections_include_full_entry_bodies_inv_mem_18() {
    // INV-MEM-18: sharded kind injects full active entries from shard pages.
    let fixture = Fixture::new("render-sharded");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let mut store = open_store(&fixture, &bot_id, Arc::new(AcceptAllResolver));
    store
        .commit(Batch::new(BatchActor::Collector).with_ops(vec![
            MemoryOp::SetPageHeader {
                page: PagePath::parse("knowledge.md").unwrap(),
                header: "# Knowledge\nCustom root header".to_owned(),
            },
            MemoryOp::AddEntry {
                target: PagePath::parse("knowledge/topic.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![msg.clone()],
                    "Shard knowledge\nbody",
                ),
            },
        ]))
        .expect("seed shard");
    let rendered = render_context(&store.view(), &MemoryConfig::default(), "2027-01-01", None)
        .expect("render");
    assert!(
        rendered.contains("## K-0001 [knowledge/topic.md active 2027-01-01 collect pinned=false]")
    );
    assert!(rendered.contains("Shard knowledge\nbody"));
    assert!(!rendered.contains("memory_read"));
    assert!(!rendered.contains("- page:knowledge/topic.md"));
    assert_eq!(
        rendered
            .lines()
            .filter(|line| line.starts_with("<memory_") && line.ends_with('>'))
            .count(),
        1,
        "only the index memory section may appear (usage is a static system section)"
    );
    let payload = agos_domain::MemoryContextPayload {
        body: rendered.clone(),
    };
    let rendered_block = render_special_block(
        agos_domain::SpecialKind::MemoryContext,
        &agos_domain::SpecialPayload::MemoryContext(payload.clone()),
    )
    .expect("memory context special render");
    let block = agos_domain::SpecialBlock::new(
        agos_domain::SpecialPayload::MemoryContext(payload),
        Provenance::Memory,
    )
    .expect("memory context special block");
    assert_eq!(block.kind, agos_domain::SpecialKind::MemoryContext);
    assert_eq!(block.marker, MEMORY_CONTEXT_MARKER);
    assert_eq!(block.provenance, Provenance::Memory);
    assert_eq!(rendered_block.matches(MEMORY_CONTEXT_MARKER).count(), 1);
    assert!(rendered_block.contains(&rendered));
}

#[test]
fn prompt_versions_are_recorded_tokens() {
    assert_eq!(USAGE_PROMPT_VERSION, "usage@8");
    assert_eq!(RECALL_PROMPT_VERSION, "recall@2");
    assert_eq!(COLLECT_PROMPT_VERSION, "collect@4");
    assert_eq!(TIDY_PROMPT_VERSION, "tidy@3");
    let _ = filter_history;
}
