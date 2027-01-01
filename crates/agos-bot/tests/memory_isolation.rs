//! Cross-Bot isolation, path non-exposure, deleted-Bot gate, and read-only tool
//! isolation tests.
//!
//! Spec: docs/architecture/memory-store.md, docs/architecture/memory-retrieval.md,
//! docs/architecture/tools.md

mod memory_common;

use std::fs;
use std::sync::Arc;

use agos_bot::memory::{
    EntryListQuery, EntrySearchQuery, JournalQuery, MemoryCategory, MemoryError, MemoryOrigin,
    MemoryPath, MemoryToolHandler, MemoryToolHook, TOOL_MEMORY_JOURNAL_READ,
    TOOL_MEMORY_JOURNAL_SEARCH, TOOL_MEMORY_LIST, TOOL_MEMORY_READ, TOOL_MEMORY_SEARCH,
    is_memory_tool, memory_tool_specs,
};
use agos_thread::{ToolHook, ToolWaitability};
use serde_json::json;

use memory_common::{
    TempHome, bot, journal_record, memory_dir, open_memory, read_text, sample_entry,
};

#[test]
fn inv_mem_1_cross_bot_read_write_search_journal_and_tool_are_rejected() {
    // INV-MEM-1: every memory interface derives its namespace from the caller
    // Bot identity and rejects cross-Bot reads, searches, writes, and tools.
    let home = TempHome::new();
    let owner = bot(1);
    let intruder = bot(2);
    let store = Arc::new(open_memory(&home, &owner));
    let rule = store
        .append_entry(
            &owner,
            memory_common::draft(MemoryCategory::Rules, "owner only rule"),
        )
        .expect("owner append");
    store
        .append_journal(
            &owner,
            journal_record("J-0001", "2027-01-01", "thr_1", "turn_1", "owner summary"),
        )
        .expect("owner journal");

    assert!(matches!(
        store.list_entries(&intruder, &EntryListQuery::default()),
        Err(MemoryError::CrossBotAccess)
    ));
    assert!(matches!(
        store.search_entries(&intruder, &EntrySearchQuery::new("owner")),
        Err(MemoryError::CrossBotAccess)
    ));
    assert!(matches!(
        store.read_entry(&intruder, "R-0001"),
        Err(MemoryError::CrossBotAccess)
    ));
    assert!(matches!(
        store.read_file_entries(&intruder, &MemoryPath::parse("rules.md").expect("path")),
        Err(MemoryError::CrossBotAccess)
    ));
    assert!(matches!(
        store.list_files(&intruder),
        Err(MemoryError::CrossBotAccess)
    ));
    assert!(matches!(
        store.index_snapshot(&intruder),
        Err(MemoryError::CrossBotAccess)
    ));
    assert!(matches!(
        store.state_snapshot(&intruder),
        Err(MemoryError::CrossBotAccess)
    ));
    assert!(matches!(
        store.diagnostics(&intruder),
        Err(MemoryError::CrossBotAccess)
    ));
    assert!(matches!(
        store.append_entry(
            &intruder,
            memory_common::draft(MemoryCategory::Rules, "intruder write")
        ),
        Err(MemoryError::CrossBotAccess)
    ));
    let replacement = sample_entry("R-0001", MemoryCategory::Rules, "hijacked");
    assert!(matches!(
        store.update_entry(&intruder, MemoryOrigin::User, replacement),
        Err(MemoryError::CrossBotAccess)
    ));
    assert!(matches!(
        store.delete_entry(&intruder, MemoryOrigin::User, rule.id),
        Err(MemoryError::CrossBotAccess)
    ));
    assert!(matches!(
        store.apply_staged_text(
            &intruder,
            MemoryOrigin::User,
            vec![(
                MemoryPath::parse("rules.md").expect("path"),
                b"tampered".to_vec()
            )],
        ),
        Err(MemoryError::CrossBotAccess)
    ));
    assert!(matches!(
        store.search_journal(&intruder, &JournalQuery::default()),
        Err(MemoryError::CrossBotAccess)
    ));
    assert!(matches!(
        store.read_journal(&intruder, &JournalQuery::default(), None),
        Err(MemoryError::CrossBotAccess)
    ));
    assert!(matches!(
        store.append_journal(
            &intruder,
            journal_record("J-0002", "2027-01-01", "thr_9", "turn_9", "intruder")
        ),
        Err(MemoryError::CrossBotAccess)
    ));

    // Owner data is intact and the intruder's namespace was never created.
    let detail = store.read_entry(&owner, "R-0001").expect("owner read");
    assert_eq!(detail.entry.body, "owner only rule");
    assert!(
        !home
            .path()
            .join("bots")
            .join(intruder.id().as_str())
            .exists()
    );

    let handler = MemoryToolHandler::new(Arc::clone(&store));
    assert!(matches!(
        handler.execute(intruder.id(), TOOL_MEMORY_LIST, &json!({})),
        Err(MemoryError::CrossBotAccess)
    ));
    assert!(matches!(
        handler.execute(intruder.id(), TOOL_MEMORY_READ, &json!({"id": "R-0001"})),
        Err(MemoryError::CrossBotAccess)
    ));
    assert!(matches!(
        handler.execute(
            intruder.id(),
            TOOL_MEMORY_SEARCH,
            &json!({"query": "owner"})
        ),
        Err(MemoryError::CrossBotAccess)
    ));
    assert!(matches!(
        handler.execute_for_bot(&intruder, TOOL_MEMORY_LIST, &json!({})),
        Err(MemoryError::CrossBotAccess)
    ));
    assert!(
        handler
            .execute(owner.id(), TOOL_MEMORY_LIST, &json!({}))
            .is_ok()
    );
}

#[test]
fn inv_mem_2_real_disk_paths_never_appear_in_results_errors_or_diagnostics() {
    // INV-MEM-2: real memory disk paths are never exposed by logs, results,
    // errors, diagnostics, or tool outputs; only logical references are used.
    let home = TempHome::new();
    let active = bot(1);
    let store = Arc::new(open_memory(&home, &active));
    store
        .append_entry(
            &active,
            memory_common::draft(MemoryCategory::Rules, "visible logical entry"),
        )
        .expect("append");
    store
        .append_journal(
            &active,
            journal_record("J-0001", "2027-01-01", "thr_1", "turn_1", "visible journal"),
        )
        .expect("journal");
    // Produce a diagnostic and error without exposing physical paths.
    let dir = memory_dir(&home, &active);
    fs::write(
        dir.join("rules.md"),
        format!("{}\n- [R-0009] broken\n", read_text(&dir.join("rules.md"))),
    )
    .expect("append malformed");
    let reopened = Arc::new(open_memory(&home, &active));

    let home_text = home.path().to_string_lossy().into_owned();
    let memory_dir_text = dir.to_string_lossy().into_owned();
    let diagnostics = reopened.diagnostics(&active).expect("diagnostics");
    let diag_text = format!("{diagnostics:?}");
    assert!(!diag_text.contains(&home_text));
    assert!(!diag_text.contains(&memory_dir_text));

    let handler = MemoryToolHandler::new(Arc::clone(&reopened));
    let outputs = vec![
        handler.execute(active.id(), TOOL_MEMORY_LIST, &json!({})),
        handler.execute(active.id(), TOOL_MEMORY_READ, &json!({"id": "R-0001"})),
        handler.execute(
            active.id(),
            TOOL_MEMORY_SEARCH,
            &json!({"query": "logical"}),
        ),
        handler.execute(
            active.id(),
            TOOL_MEMORY_JOURNAL_SEARCH,
            &json!({"date": "2027-01-01"}),
        ),
        handler.execute(
            active.id(),
            TOOL_MEMORY_JOURNAL_READ,
            &json!({"date": "2027-01-01", "line": 1}),
        ),
    ];
    for output in outputs {
        let value = output.expect("tool read result");
        let text = value.to_string();
        assert!(!text.contains(&home_text), "leaked home path: {text}");
        assert!(
            !text.contains(&memory_dir_text),
            "leaked memory path: {text}"
        );
        assert!(!text.contains("rules.md") || text.contains("rules.md#"));
    }
    let list = handler
        .execute(active.id(), TOOL_MEMORY_LIST, &json!({}))
        .expect("list")
        .to_string();
    assert!(list.contains("\"logical_path\":\"rules.md\""));
    assert!(list.contains("\"logical_path\":\"journal/2027-01-01.jsonl\""));

    // Error displays and tool errors are sanitized.
    let error = handler
        .execute(
            active.id(),
            TOOL_MEMORY_READ,
            &json!({"ref": "../../etc/passwd#R-0001"}),
        )
        .expect_err("invalid logical ref");
    assert!(!error.to_string().contains(&home_text));
    assert!(!format!("{error:?}").contains(&home_text));
    let error = MemoryError::Io {
        operation: "read",
        kind: std::io::ErrorKind::PermissionDenied,
    };
    assert!(!error.to_string().contains('/'));
}

#[test]
fn inv_mem_1_bot_delete_lifecycle_gate_rejects_all_memory_entry_points() {
    // INV-MEM-1: deleted Bots have no accessible memory namespace at any entry
    // point (store queries/writes, journal, derived index, tools).
    let home = TempHome::new();
    let active = bot(1);
    let store = Arc::new(open_memory(&home, &active));
    store
        .append_entry(
            &active,
            memory_common::draft(MemoryCategory::Facts, "persisted fact"),
        )
        .expect("append");
    store
        .append_journal(
            &active,
            journal_record("J-0001", "2027-01-01", "thr_1", "turn_1", "summary"),
        )
        .expect("journal");
    let handler = MemoryToolHandler::new(Arc::clone(&store));
    assert!(
        handler
            .execute(active.id(), TOOL_MEMORY_LIST, &json!({}))
            .is_ok()
    );

    store.mark_bot_deleted(active.id()).expect("mark deleted");
    let deleted = memory_common::deleted_bot(1);
    for error in [
        store
            .list_entries(&active, &EntryListQuery::default())
            .map(|_| ()),
        store
            .search_entries(&active, &EntrySearchQuery::new("fact"))
            .map(|_| ()),
        store.read_entry(&active, "F-0001").map(|_| ()),
        store.list_files(&active).map(|_| ()),
        store.state_snapshot(&active).map(|_| ()),
        store.index_snapshot(&active).map(|_| ()),
        store.diagnostics(&active).map(|_| ()),
        store
            .append_entry(&active, memory_common::draft(MemoryCategory::Rules, "no"))
            .map(|_| ()),
        store
            .update_entry(
                &active,
                MemoryOrigin::User,
                sample_entry("F-0001", MemoryCategory::Facts, "edit"),
            )
            .map(|_| ()),
        store
            .delete_entry(
                &active,
                MemoryOrigin::User,
                sample_entry("F-0001", MemoryCategory::Facts, "x").id,
            )
            .map(|_| ()),
        store
            .search_journal(&active, &JournalQuery::default())
            .map(|_| ()),
        store
            .read_journal(&active, &JournalQuery::default(), None)
            .map(|_| ()),
        store
            .append_journal(
                &active,
                journal_record("J-0002", "2027-01-01", "thr_2", "turn_2", "no"),
            )
            .map(|_| ()),
        handler
            .execute(active.id(), TOOL_MEMORY_LIST, &json!({}))
            .map(|_| ()),
        handler
            .execute_for_bot(&active, TOOL_MEMORY_LIST, &json!({}))
            .map(|_| ()),
        handler
            .execute_for_bot(&deleted, TOOL_MEMORY_LIST, &json!({}))
            .map(|_| ()),
    ] {
        assert!(
            matches!(error, Err(MemoryError::BotInactive)),
            "gate must reject: {error:?}"
        );
    }

    // Deferred physical cleanup keeps files on disk until an explicit cleanup.
    let dir = memory_dir(&home, &active);
    assert!(dir.join("facts.md").is_file());
    assert!(dir.join("journal").join("2027-01-01.jsonl").is_file());

    // Lifecycle-visible gate helper matches deleted status.
    assert!(!agos_bot::memory::namespace_accessible(&deleted));
}

#[test]
fn inv_tool_2_memory_tools_are_readonly_isolated_and_return_logical_refs() {
    // INV-TOOL-2: native memory read-only tools enforce caller-Bot isolation,
    // never mutate memory or journal files, expose no write tools, and return
    // logical references instead of physical disk paths.
    let home = TempHome::new();
    let active = bot(1);
    let store = Arc::new(open_memory(&home, &active));
    store
        .append_entry(
            &active,
            memory_common::draft(MemoryCategory::Rules, "Keep answers concise."),
        )
        .expect("append");
    store
        .append_journal(
            &active,
            journal_record(
                "J-0001",
                "2027-01-01",
                "thr_1",
                "turn_1",
                "Concise style discussed",
            ),
        )
        .expect("journal");
    let dir = memory_dir(&home, &active);
    let before: Vec<(String, Vec<u8>)> = memory_common::file_names_recursive(&dir)
        .into_iter()
        .map(|name| {
            let bytes = fs::read(dir.join(&name)).expect("read before");
            (name, bytes)
        })
        .collect();

    let specs = memory_tool_specs();
    assert_eq!(specs.len(), 5);
    let names: Vec<&str> = specs.iter().map(|spec| spec.name.as_str()).collect();
    assert_eq!(
        names,
        vec![
            TOOL_MEMORY_LIST,
            TOOL_MEMORY_READ,
            TOOL_MEMORY_SEARCH,
            TOOL_MEMORY_JOURNAL_SEARCH,
            TOOL_MEMORY_JOURNAL_READ,
        ]
    );
    for spec in &specs {
        assert_eq!(spec.waitability, ToolWaitability::NonWaitable);
        assert!(is_memory_tool(&spec.name));
        assert!(spec.description.as_deref().is_some_and(
            |description| description.contains("read")
                || description.contains("Search")
                || description.contains("Read")
        ));
    }
    assert!(!is_memory_tool("memory_write"));
    assert!(!is_memory_tool("memory_update"));
    assert!(!is_memory_tool("memory_delete"));

    let hook = MemoryToolHook::new(Arc::clone(&store));
    let thread_id = agos_domain::ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a01")
        .expect("thread id");
    let hook_specs = ToolHook::tool_specs(&hook, &thread_id);
    assert_eq!(hook_specs.len(), 5);
    assert_eq!(hook.handler().tool_specs().len(), 5);

    let handler = MemoryToolHandler::new(Arc::clone(&store));
    assert!(
        handler
            .execute(active.id(), TOOL_MEMORY_READ, &json!({"id": "R-0001"}))
            .expect("read")
            .get("logical_ref")
            .is_none()
    );
    let read = handler
        .execute(
            active.id(),
            TOOL_MEMORY_READ,
            &json!({"ref": "rules.md#R-0001"}),
        )
        .expect("read ref");
    assert_eq!(read["reference"], "rules.md#R-0001");
    assert_eq!(read["logical_path"], "rules.md");
    assert_eq!(read["line_start"], 1);
    let read_file = handler
        .execute(active.id(), TOOL_MEMORY_READ, &json!({"path": "rules.md"}))
        .expect("read file");
    assert_eq!(read_file["count"], 1);
    let search = handler
        .execute(
            active.id(),
            TOOL_MEMORY_SEARCH,
            &json!({"query": "concise"}),
        )
        .expect("search");
    assert_eq!(search["count"], 1);
    assert_eq!(search["matches"][0]["logical_ref"], "rules.md#R-0001");
    let journal_search = handler
        .execute(
            active.id(),
            TOOL_MEMORY_JOURNAL_SEARCH,
            &json!({"date": "2027-01-01", "keyword": "concise"}),
        )
        .expect("journal search");
    assert_eq!(journal_search["count"], 1);
    assert_eq!(
        journal_search["hits"][0]["logical_ref"],
        "journal/2027-01-01.jsonl#1"
    );
    let journal_read = handler
        .execute(
            active.id(),
            TOOL_MEMORY_JOURNAL_READ,
            &json!({"date": "2027-01-01", "line": 1}),
        )
        .expect("journal read");
    assert_eq!(journal_read["count"], 1);
    assert_eq!(journal_read["records"][0]["thread_id"], "thr_1");

    // No write tools exist; write-like names and traversal/read-only failures
    // are returned as sanitized errors.
    for (name, input) in [
        ("memory_write", json!({"body": "x"})),
        ("memory_delete", json!({"id": "R-0001"})),
        (TOOL_MEMORY_READ, json!({"ref": "../rules.md#R-0001"})),
        (
            TOOL_MEMORY_READ,
            json!({"path": "journal/2027-01-01.jsonl"}),
        ),
        (TOOL_MEMORY_JOURNAL_READ, json!({"date": "../2027-01-01"})),
        (TOOL_MEMORY_SEARCH, json!({"query": 123})),
    ] {
        let error = handler
            .execute(active.id(), name, &input)
            .expect_err("must fail");
        assert!(
            !error
                .to_string()
                .contains(&home.path().to_string_lossy().into_owned())
        );
    }

    // Every read-only call left memory, journal, state, and index byte-identical.
    let after: Vec<(String, Vec<u8>)> = memory_common::file_names_recursive(&dir)
        .into_iter()
        .map(|name| {
            let bytes = fs::read(dir.join(&name)).expect("read after");
            (name, bytes)
        })
        .collect();
    assert_eq!(before, after);
}
