//! Memory schema, paths, configuration, and basic storage tests.
//!
//! Spec: docs/architecture/memory-store.md

mod memory_common;

use std::fs;

use agos_bot::memory::{
    EntryListQuery, EntrySearchQuery, JournalQuery, MemoryCategory, MemoryConfig, MemoryError,
    MemoryOrigin, MemoryPath, MemoryScope, MemoryStatus, NewEntry, TimeOfDay, parse_entries_file,
    parse_entry_locator,
};
use memory_common::{
    TempHome, bot, config, deleted_bot, draft, journal_record, memory_dir, open_memory, open_store,
    read_text, sample_entry,
};

#[test]
#[allow(clippy::field_reassign_with_default)]
fn memory_config_defaults_and_validation_match_spec() {
    let config = MemoryConfig::default();
    assert!(config.enabled);
    assert_eq!(config.timely.timeout_ms, 60_000);
    assert_eq!(config.tidy.window_start, TimeOfDay { hour: 3, minute: 0 });
    assert_eq!(config.tidy.window_end, TimeOfDay { hour: 8, minute: 0 });
    assert_eq!(config.tidy.window_start.to_string(), "03:00");
    assert_eq!(config.tidy.window_end.to_string(), "08:00");
    assert_eq!(config.tidy.idle_seconds, 0);
    assert_eq!(config.tidy.max_concurrent_per_bot, 1);
    assert_eq!(config.tidy.max_concurrent_global, 2);
    assert_eq!(config.tidy.timeout_ms, 600_000);
    assert_eq!(config.tidy.failure_backoff_ms, 60_000);
    assert_eq!(config.wake_context_max_lines, 200);
    assert_eq!(config.background_priority, 200);
    assert_eq!(config.rules_entry_soft_lines, 100);
    assert_eq!(config.shard_soft_lines, 200);
    assert_eq!(config.max_entry_chars, 2_000);
    assert!(config.validate().is_ok());

    for (value, expected) in [("00:00", 0), ("23:59", 23 * 60 + 59), ("08:05", 8 * 60 + 5)] {
        let parsed = TimeOfDay::parse(value).expect("valid time");
        assert_eq!(parsed.hour as u32 * 60 + parsed.minute as u32, expected);
    }
    for bad in ["24:00", "23:60", "8:00", "0800", "aa:bb", "12:3"] {
        assert!(TimeOfDay::parse(bad).is_err(), "must reject {bad}");
    }

    let mut invalid = MemoryConfig::default();
    invalid.timely.timeout_ms = 0;
    assert!(invalid.validate().is_err());
    invalid = MemoryConfig::default();
    invalid.tidy.timeout_ms = 0;
    assert!(invalid.validate().is_err());
    invalid = MemoryConfig::default();
    invalid.tidy.window_start = invalid.tidy.window_end;
    assert!(invalid.validate().is_err());
    invalid = MemoryConfig::default();
    invalid.tidy.max_concurrent_per_bot = 0;
    assert!(invalid.validate().is_err());
    invalid = MemoryConfig::default();
    invalid.tidy.max_concurrent_global = 0;
    assert!(invalid.validate().is_err());
    invalid = MemoryConfig::default();
    invalid.wake_context_max_lines = 0;
    assert!(invalid.validate().is_err());
    invalid = MemoryConfig::default();
    invalid.rules_entry_soft_lines = 0;
    assert!(invalid.validate().is_err());
    invalid = MemoryConfig::default();
    invalid.shard_soft_lines = 0;
    assert!(invalid.validate().is_err());
    invalid = MemoryConfig::default();
    invalid.max_entry_chars = 0;
    assert!(invalid.validate().is_err());

    let mut custom = MemoryConfig::default();
    custom.enabled = false;
    custom.background_priority = 0;
    custom.tidy.window_start = TimeOfDay::parse("01:30").expect("valid");
    custom.tidy.window_end = TimeOfDay::parse("02:30").expect("valid");
    assert!(custom.validate().is_ok());

    let home = TempHome::new();
    let active = bot(1);
    let opened = open_store(&home, &active, custom);
    assert_eq!(opened.owner_bot_id(), active.id());
}

#[test]
fn entry_schema_roundtrip_flat_and_knowledge_formats_with_all_metadata() {
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);

    let mut rules_draft = draft(
        MemoryCategory::Rules,
        "Always answer ratio questions with numbers.",
    )
    .with_origin(MemoryOrigin::User)
    .with_title("Answer style")
    .with_tags(vec!["style".to_owned(), "ratio".to_owned()])
    .with_scope(MemoryScope::Project("alpha".to_owned()));
    rules_draft.expires = Some("2028-12-31".to_owned());
    rules_draft.pinned = true;
    rules_draft.replaces = Some("R-0009".parse().expect("id"));
    rules_draft.supersedes = Some("R-0010".parse().expect("id"));
    rules_draft.by = Some("R-0011".parse().expect("id"));
    let rules = store
        .append_entry(&active, rules_draft)
        .expect("append rule");
    assert_eq!(rules.id.to_canonical_string(), "R-0001");
    assert_eq!(rules.status, MemoryStatus::Active);
    assert!(rules.user && rules.pinned);

    let facts = store
        .append_entry(
            &active,
            draft(MemoryCategory::Facts, "User's timezone is UTC+8.")
                .with_origin(MemoryOrigin::Extract)
                .with_tags(vec!["timezone".to_owned()]),
        )
        .expect("append fact");
    assert_eq!(facts.id.to_canonical_string(), "F-0001");

    let mut knowledge_draft = draft(
        MemoryCategory::Knowledge,
        "Summary: Fix flaky CI retries.\nScenario: CI timeout.\nSteps:\n1. Check logs\n2. Retry once\nPitfalls: Do not mask failures\nVerification: All jobs green\nConfirmation: user confirmed",
    )
    .with_origin(MemoryOrigin::Tidy)
    .with_title("Flaky CI recovery");
    knowledge_draft.expires = Some("2027-06-01".to_owned());
    let knowledge = store
        .append_entry(&active, knowledge_draft)
        .expect("append knowledge");
    assert_eq!(knowledge.id.to_canonical_string(), "K-0001");

    let dir = memory_dir(&home, &active);
    let rules_text = read_text(&dir.join("rules.md"));
    assert!(rules_text.starts_with("- [R-0001] "));
    assert!(rules_text.contains("Always answer ratio questions with numbers."));
    assert!(rules_text.contains("<!-- agos-memory-meta: "));
    let facts_text = read_text(&dir.join("facts.md"));
    assert!(facts_text.contains("[F-0001]"));
    let knowledge_text = read_text(&dir.join("knowledge.md"));
    assert!(knowledge_text.contains("## [K-0001] Flaky CI recovery"));
    assert!(knowledge_text.contains("Steps:\n1. Check logs"));

    let reopened = open_memory(&home, &active);
    let read_rules = reopened.read_entry(&active, "R-0001").expect("read rule");
    assert_eq!(read_rules.entry, rules);
    assert_eq!(read_rules.logical_path, "rules.md");
    assert_eq!(read_rules.reference, "rules.md#R-0001");
    assert_eq!(read_rules.line_start, 1);
    assert_eq!(read_rules.line_end, 1);
    let read_facts = reopened
        .read_entry(&active, "facts.md#F-0001")
        .expect("read fact ref");
    assert_eq!(read_facts.entry, facts);
    let read_k = reopened
        .read_entry(&active, "knowledge#K-0001")
        .expect("read knowledge ref");
    assert_eq!(read_k.entry, knowledge);
    assert_eq!(read_k.line_start, 1);
    assert!(read_k.line_end >= 3);

    let summaries = reopened
        .list_entries(&active, &EntryListQuery::default())
        .expect("list");
    assert_eq!(summaries.len(), 3);
    assert_eq!(summaries[0].id, "R-0001");
    assert_eq!(summaries[1].id, "K-0001");
    assert_eq!(summaries[2].id, "F-0001");
    let files = reopened.list_files(&active).expect("list files");
    assert!(files.iter().any(|file| file.logical_path == "rules.md"));
    assert!(files.iter().any(|file| file.logical_path == "knowledge.md"));
    assert!(files.iter().any(|file| file.logical_path == "facts.md"));
}

#[test]
fn entry_schema_shard_parsing_and_existing_shard_files() {
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    let shard = MemoryPath::parse("facts/project-x.md").expect("shard path");
    let entry = store
        .append_entry(
            &active,
            draft(MemoryCategory::Facts, "Project X uses Rust 2024 edition.")
                .with_path(shard.clone()),
        )
        .expect("append shard entry");
    assert_eq!(entry.id.to_canonical_string(), "F-0001");
    let shard_path = memory_dir(&home, &active)
        .join("facts")
        .join("project-x.md");
    assert!(shard_path.is_file());

    // P3-style shard content with a human-readable heading + instruction prose
    // before an entry must parse cleanly; prose lines are ignored.
    let existing = read_text(&shard_path);
    let with_prose = format!("# Project X facts\nRead this shard for Project X.\n\n{existing}");
    fs::write(&shard_path, with_prose).expect("write shard prose");
    let reopened = open_memory(&home, &active);
    let detail = reopened
        .read_entry(&active, "facts/project-x.md#F-0001")
        .expect("read shard entry");
    assert_eq!(detail.entry.body, "Project X uses Rust 2024 edition.");
    assert!(detail.line_start > 1);
    let files = reopened.list_files(&active).expect("list files");
    let shard_summary = files
        .iter()
        .find(|file| file.logical_path == "facts/project-x.md")
        .expect("shard listed");
    assert_eq!(shard_summary.entry_ids, vec!["F-0001".to_owned()]);
    assert_eq!(shard_summary.category, Some(MemoryCategory::Facts));

    // Knowledge shard with multiple blocks and multiline bodies round-trips.
    let kshard = MemoryPath::parse("knowledge/ci.md").expect("knowledge shard");
    let first = store
        .append_entry(
            &active,
            draft(
                MemoryCategory::Knowledge,
                "Summary: first\nDetail: line two",
            )
            .with_title("First")
            .with_path(kshard.clone()),
        )
        .expect("first k");
    let second = store
        .append_entry(
            &active,
            draft(MemoryCategory::Knowledge, "Summary: second")
                .with_title("Second")
                .with_path(kshard),
        )
        .expect("second k");
    assert_eq!(first.id.to_canonical_string(), "K-0001");
    assert_eq!(second.id.to_canonical_string(), "K-0002");
    let reopened = open_memory(&home, &active);
    let text = read_text(&memory_dir(&home, &active).join("knowledge").join("ci.md"));
    let parsed = parse_entries_file(&kshard_path(), &text, &MemoryConfig::default());
    assert!(parsed.diagnostics.is_empty());
    assert_eq!(parsed.entries.len(), 2);
    assert_eq!(
        parsed.entries[0].entry.body,
        "Summary: first\nDetail: line two"
    );
    assert_eq!(parsed.entries[1].entry.title, "Second");
    let file_entries = reopened
        .read_file_entries(
            &active,
            &MemoryPath::parse("knowledge/ci.md").expect("path"),
        )
        .expect("read file entries");
    assert_eq!(file_entries.len(), 2);
}

fn kshard_path() -> MemoryPath {
    MemoryPath::parse("knowledge/ci.md").expect("path")
}

#[test]
fn entry_id_allocation_is_monotonic_and_never_reused() {
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    let r1 = store
        .append_entry(&active, draft(MemoryCategory::Rules, "r1"))
        .expect("r1");
    let r2 = store
        .append_entry(&active, draft(MemoryCategory::Rules, "r2"))
        .expect("r2");
    assert_eq!(r1.id.to_canonical_string(), "R-0001");
    assert_eq!(r2.id.to_canonical_string(), "R-0002");
    let k1 = store
        .append_entry(&active, draft(MemoryCategory::Knowledge, "k1"))
        .expect("k1");
    let f1 = store
        .append_entry(&active, draft(MemoryCategory::Facts, "f1"))
        .expect("f1");
    assert_eq!(k1.id.to_canonical_string(), "K-0001");
    assert_eq!(f1.id.to_canonical_string(), "F-0001");

    store
        .delete_entry(&active, MemoryOrigin::User, r1.id)
        .expect("delete r1");
    let r3 = store
        .append_entry(&active, draft(MemoryCategory::Rules, "r3"))
        .expect("r3");
    assert_eq!(r3.id.to_canonical_string(), "R-0003");

    let reopened = open_memory(&home, &active);
    let r4 = reopened
        .append_entry(&active, draft(MemoryCategory::Rules, "r4"))
        .expect("r4");
    assert_eq!(r4.id.to_canonical_string(), "R-0004");
    let state = reopened.state_snapshot(&active).expect("state");
    assert_eq!(state.next_ids.rules, 5);
    assert_eq!(state.next_ids.knowledge, 2);
    assert_eq!(state.next_ids.facts, 2);
    let dir = memory_dir(&home, &active);
    assert!(dir.join("state.json").is_file());
    let entries = reopened
        .list_entries(&active, &EntryListQuery::default())
        .expect("list");
    let ids: Vec<&str> = entries.iter().map(|entry| entry.id.as_str()).collect();
    assert!(ids.contains(&"R-0002"));
    assert!(ids.contains(&"R-0003"));
    assert!(!ids.contains(&"R-0001"));
}

#[test]
#[allow(clippy::field_reassign_with_default)]
fn entry_validation_rejects_missing_fields_bad_refs_and_oversize() {
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);

    let missing_src = NewEntry::new(MemoryCategory::Rules, "2027-01-01", "body")
        .with_confirmed(vec!["user:msg_1".to_owned()]);
    assert!(matches!(
        store.append_entry(&active, missing_src),
        Err(MemoryError::InvalidEntry(_))
    ));
    let missing_confirmed = NewEntry::new(MemoryCategory::Rules, "2027-01-01", "body")
        .with_src(vec!["thread:thr_1/turn:turn_1".to_owned()]);
    assert!(matches!(
        store.append_entry(&active, missing_confirmed),
        Err(MemoryError::InvalidEntry(_))
    ));
    let bad_src = NewEntry::new(MemoryCategory::Rules, "2027-01-01", "body")
        .with_src(vec!["not-a-ref".to_owned()])
        .with_confirmed(vec!["user:msg_1".to_owned()]);
    assert!(matches!(
        store.append_entry(&active, bad_src),
        Err(MemoryError::InvalidEntry(_))
    ));
    let bad_date = NewEntry::new(MemoryCategory::Rules, "2027-02-30", "body")
        .with_src(vec!["thread:thr_1/turn:turn_1".to_owned()])
        .with_confirmed(vec!["user:msg_1".to_owned()]);
    assert!(matches!(
        store.append_entry(&active, bad_date),
        Err(MemoryError::InvalidEntry(_))
    ));
    let bad_scope = NewEntry::new(MemoryCategory::Rules, "2027-01-01", "body")
        .with_scope(MemoryScope::Project(String::new()))
        .with_src(vec!["thread:thr_1/turn:turn_1".to_owned()])
        .with_confirmed(vec!["user:msg_1".to_owned()]);
    assert!(matches!(
        store.append_entry(&active, bad_scope),
        Err(MemoryError::InvalidEntry(_))
    ));
    let bad_relation = NewEntry {
        replaces: Some("F-0001".parse().expect("id")),
        ..draft(MemoryCategory::Rules, "body")
    };
    assert!(matches!(
        store.append_entry(&active, bad_relation),
        Err(MemoryError::InvalidEntry(_))
    ));
    let newline_body = draft(MemoryCategory::Facts, "line1\nline2");
    assert!(matches!(
        store.append_entry(&active, newline_body),
        Err(MemoryError::InvalidEntry(_))
    ));
    let marker_body = draft(MemoryCategory::Rules, "x <!-- agos-memory-meta: {} -->");
    assert!(matches!(
        store.append_entry(&active, marker_body),
        Err(MemoryError::InvalidEntry(_))
    ));
    let bad_tag = draft(MemoryCategory::Rules, "body").with_tags(vec!["bad tag".to_owned()]);
    assert!(matches!(
        store.append_entry(&active, bad_tag),
        Err(MemoryError::InvalidEntry(_))
    ));

    // Oversize entry rejects via max_entry_chars without truncating user text.
    let mut tiny = MemoryConfig::default();
    tiny.max_entry_chars = 16;
    let tiny_store = open_store(&home, &active, tiny);
    let long = draft(MemoryCategory::Rules, "01234567890123456789");
    assert!(matches!(
        tiny_store.append_entry(&active, long),
        Err(MemoryError::TooLarge(_))
    ));

    // Failed validations neither consume IDs nor create files.
    let first_ok = store
        .append_entry(&active, draft(MemoryCategory::Rules, "valid"))
        .expect("valid append");
    assert_eq!(first_ok.id.to_canonical_string(), "R-0001");
    let dir = memory_dir(&home, &active);
    assert!(!dir.join("facts.md").exists());
    assert!(!dir.join("knowledge.md").exists());

    // Invalid entry passed to update is rejected without corrupting old file.
    let mut bad_update = sample_entry("R-0001", MemoryCategory::Rules, "changed");
    bad_update.src.clear();
    assert!(
        store
            .update_entry(&active, MemoryOrigin::User, bad_update)
            .is_err()
    );
    assert_eq!(
        store
            .read_entry(&active, "R-0001")
            .expect("still old")
            .entry
            .body,
        "valid"
    );

    // Locator parsing validates category and path.
    assert!(parse_entry_locator("R-0001").is_ok());
    assert!(parse_entry_locator("rules.md#R-0001").is_ok());
    assert!(parse_entry_locator("facts.md#R-0001").is_err());
    assert!(parse_entry_locator("journal/2027-01-01.jsonl#R-0001").is_err());
    assert!(parse_entry_locator("R-1").is_err());
}

#[test]
fn memory_path_whitelist_and_traversal_rejection() {
    for valid in [
        "rules.md",
        "facts.md",
        "knowledge.md",
        "rules/global.md",
        "facts/project-x.md",
        "knowledge/topic_1.md",
        "journal/2027-01-01.jsonl",
        "journal/2028-02-29.jsonl",
    ] {
        let path = MemoryPath::parse(valid).unwrap_or_else(|error| panic!("{valid}: {error}"));
        assert_eq!(path.to_logical_string(), valid);
    }
    for invalid in [
        "",
        "../rules.md",
        "/rules.md",
        "rules/../evil.md",
        "rules/sub/extra.md",
        "rules/.hidden.md",
        "rules/a\\b.md",
        "rules/evil.txt",
        "journal/2027-02-29.jsonl",
        "journal/2027-13-01.jsonl",
        "journal/../2027-01-01.jsonl",
        "journal/2027-01-01.txt",
        "state.json",
        "index/entries.jsonl",
        "rules/a\nb.md",
    ] {
        assert!(
            MemoryPath::parse(invalid).is_err(),
            "path must be rejected: {invalid:?}"
        );
    }
    // Constructing an invalid path variant directly still fails secure
    // resolution / staging validation (path components are never trusted).
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    let invalid_shard = MemoryPath::Shard {
        category: MemoryCategory::Rules,
        name: "../escape".to_owned(),
    };
    let error = store
        .apply_staged_text(
            &active,
            MemoryOrigin::User,
            vec![(invalid_shard, b"anything".to_vec())],
        )
        .expect_err("invalid shard path must fail");
    assert!(matches!(
        error,
        MemoryError::InvalidPath(_) | MemoryError::StagedWrite(_)
    ));
    let invalid_journal = MemoryPath::Journal {
        date: "../../escape".to_owned(),
    };
    let error = store
        .apply_staged_text(
            &active,
            MemoryOrigin::User,
            vec![(invalid_journal, b"{}".to_vec())],
        )
        .expect_err("journal is never staged writable");
    assert!(matches!(error, MemoryError::ReadOnly(_)));
}

#[test]
fn deleted_bot_open_and_rulemaker_gate() {
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    store
        .append_entry(&active, draft(MemoryCategory::Facts, "kept on disk"))
        .expect("append");

    let deleted = deleted_bot(1);
    assert!(matches!(
        agos_bot::memory::MemoryStore::open(home.path(), &deleted, config()),
        Err(MemoryError::BotInactive)
    ));

    // mark_bot_deleted gates every entry point even with a stale active Bot.
    store.mark_bot_deleted(active.id()).expect("mark deleted");
    assert!(matches!(
        store.list_entries(&active, &EntryListQuery::default()),
        Err(MemoryError::BotInactive)
    ));
    assert!(matches!(
        store.read_entry(&active, "F-0001"),
        Err(MemoryError::BotInactive)
    ));
    assert!(matches!(
        store.append_entry(&active, draft(MemoryCategory::Rules, "blocked")),
        Err(MemoryError::BotInactive)
    ));
    assert!(matches!(
        store.search_journal(&active, &Default::default()),
        Err(MemoryError::BotInactive)
    ));
    assert!(matches!(
        store.state_snapshot(&active),
        Err(MemoryError::BotInactive)
    ));

    // Deferred physical cleanup: memory files remain on disk untouched.
    let dir = memory_dir(&home, &active);
    assert!(dir.join("facts.md").is_file());
    assert!(read_text(&dir.join("facts.md")).contains("kept on disk"));

    // Cross-bot mark deletion is rejected.
    assert!(matches!(
        store.mark_bot_deleted(&memory_common::bot_id(2)),
        Err(MemoryError::CrossBotAccess)
    ));
}

#[test]
fn read_only_queries_search_and_index_snapshot() {
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    store
        .append_entry(
            &active,
            draft(
                MemoryCategory::Rules,
                "Always answer with conclusions first.",
            )
            .with_tags(vec!["style".to_owned()]),
        )
        .expect("r1");
    store
        .append_entry(
            &active,
            draft(
                MemoryCategory::Facts,
                "User prefers Rust for backend services.",
            )
            .with_scope(MemoryScope::Topic("backend".to_owned())),
        )
        .expect("f1");
    let superseded = store
        .append_entry(
            &active,
            draft(MemoryCategory::Facts, "Old preference about tabs."),
        )
        .expect("f2");
    let mut updated = superseded.clone();
    updated.status = MemoryStatus::Superseded;
    updated.by = Some("F-0003".parse().expect("id"));
    // Update needs a same-category target; create a successor first.
    let successor = store
        .append_entry(
            &active,
            draft(MemoryCategory::Facts, "New preference about spaces."),
        )
        .expect("f3");
    assert_eq!(successor.id.to_canonical_string(), "F-0003");
    let mut updated = store.read_entry(&active, "F-0002").expect("f2").entry;
    updated.status = MemoryStatus::Superseded;
    updated.by = Some(successor.id);
    store
        .update_entry(&active, MemoryOrigin::User, updated)
        .expect("supersede");

    let active_only = store
        .list_entries(&active, &EntryListQuery::default())
        .expect("list active");
    let ids: Vec<&str> = active_only.iter().map(|entry| entry.id.as_str()).collect();
    assert_eq!(ids, vec!["R-0001", "F-0001", "F-0003"]);
    let all = store
        .list_entries(
            &active,
            &EntryListQuery {
                include_inactive: true,
                ..EntryListQuery::default()
            },
        )
        .expect("list all");
    assert_eq!(all.len(), 4);
    let only_superseded = store
        .list_entries(
            &active,
            &EntryListQuery {
                status: Some(MemoryStatus::Superseded),
                ..EntryListQuery::default()
            },
        )
        .expect("list superseded");
    assert_eq!(only_superseded.len(), 1);
    assert_eq!(only_superseded[0].id, "F-0002");
    let filtered = store
        .list_entries(
            &active,
            &EntryListQuery {
                category: Some(MemoryCategory::Facts),
                scope: Some(MemoryScope::Topic("backend".to_owned())),
                ..EntryListQuery::default()
            },
        )
        .expect("list filtered");
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].id, "F-0001");

    let matches = store
        .search_entries(&active, &EntrySearchQuery::new("rust backend"))
        .expect("search");
    assert_eq!(matches.len(), 1);
    assert_eq!(matches[0].id, "F-0001");
    assert_eq!(matches[0].logical_path, "facts.md");
    // Superseded entries are excluded from active search.
    let matches = store
        .search_entries(&active, &EntrySearchQuery::new("preference"))
        .expect("search");
    assert_eq!(matches.len(), 1);
    assert_eq!(matches[0].id, "F-0003");
    assert!(
        store
            .search_entries(
                &active,
                &EntrySearchQuery {
                    query: "preference".to_owned(),
                    today: Some("2027-01-01".to_owned()),
                    ..EntrySearchQuery::new("preference")
                }
            )
            .is_ok()
    );
    assert!(matches!(
        store.search_entries(
            &active,
            &EntrySearchQuery {
                query: "query".to_owned(),
                limit: Some(0),
                ..EntrySearchQuery::new("query")
            }
        ),
        Err(MemoryError::InvalidEntry(_))
    ));

    let index = store.index_snapshot(&active).expect("index");
    assert_eq!(index.entries.len(), 4);
    assert_eq!(index.journal.len(), 0);
    let dir = memory_dir(&home, &active);
    assert!(dir.join("index").join("entries.jsonl").is_file());
    assert!(dir.join("index").join("manifest.json").is_file());
    let index_text = read_text(&dir.join("index").join("entries.jsonl"));
    assert!(index_text.contains("\"id\":\"R-0001\""));
    assert!(!index_text.contains(&home.path().to_string_lossy().into_owned()));

    // Persisted index is derived only; corrupting it and reopening rebuilds.
    fs::write(dir.join("index").join("entries.jsonl"), "not-json\n").expect("corrupt index");
    let reopened = open_memory(&home, &active);
    let diagnostics = reopened.diagnostics(&active).expect("diagnostics");
    assert!(diagnostics.iter().any(|diag| diag.kind == "index_rebuilt"));
    assert_eq!(
        reopened
            .list_entries(&active, &EntryListQuery::default())
            .expect("list")
            .len(),
        3
    );
    // Fake index content never becomes a search hit after rebuild.
    let mut fake = String::new();
    fake.push_str("{\"schema_version\":1,\"kind\":\"entry\",\"id\":\"R-9999\",\"category\":\"rules\",\"date\":\"2027-01-01\",\"status\":\"active\",\"scope\":\"global\",\"origin\":\"extract\",\"tags\":[],\"title\":\"\",\"snippet\":\"fake\",\"logical_path\":\"rules.md\",\"line_start\":1,\"line_end\":1,\"pinned\":false,\"user\":false}\n");
    fs::write(dir.join("index").join("entries.jsonl"), fake).expect("write fake index");
    fs::write(
        dir.join("index").join("manifest.json"),
        "{\"schema_version\":1,\"entry_count\":1,\"journal_dates\":[]}\n",
    )
    .expect("write fake manifest");
    let reopened = open_memory(&home, &active);
    assert!(
        reopened
            .search_entries(&active, &EntrySearchQuery::new("fake"))
            .expect("search")
            .is_empty()
    );
    let rebuilt_text = read_text(&dir.join("index").join("entries.jsonl"));
    assert!(!rebuilt_text.contains("R-9999"));
}

#[test]
fn entry_parse_diagnostics_skip_malformed_lines_without_crashing() {
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    store
        .append_entry(&active, draft(MemoryCategory::Rules, "good entry"))
        .expect("good");
    let dir = memory_dir(&home, &active);
    let rules_path = dir.join("rules.md");
    let text = read_text(&rules_path);
    fs::write(
        &rules_path,
        format!("{text}- [R-0002] broken without metadata\nnot an entry prose\n"),
    )
    .expect("append malformed line");
    let reopened = open_memory(&home, &active);
    let diagnostics = reopened.diagnostics(&active).expect("diagnostics");
    assert!(
        diagnostics
            .iter()
            .any(|diag| diag.kind == "entry_parse" && diag.line == Some(2))
    );
    assert!(
        diagnostics
            .iter()
            .any(|diag| diag.kind == "entry_unexpected_line" && diag.line == Some(3))
    );
    let entries = reopened
        .list_entries(&active, &EntryListQuery::default())
        .expect("list");
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].id, "R-0001");
    let ok = reopened
        .append_entry(&active, draft(MemoryCategory::Rules, "another good"))
        .expect("append after malformed");
    assert_eq!(ok.id.to_canonical_string(), "R-0002");
    // Lossy old content (malformed line + prose) is backed up, not dropped.
    let backup = read_text(&dir.join("rules.md.bak"));
    assert!(backup.contains("- [R-0002] broken without metadata"));
    assert!(backup.contains("not an entry prose"));
    let active_text = read_text(&rules_path);
    assert!(!active_text.contains("broken without metadata"));
    assert!(!active_text.contains("not an entry prose"));
    let clean = open_memory(&home, &active);
    assert!(
        clean
            .diagnostics(&active)
            .expect("diagnostics")
            .iter()
            .all(|diag| diag.kind != "entry_parse" && diag.kind != "entry_unexpected_line")
    );
}

#[test]
fn symlink_escape_is_rejected_and_outside_files_are_untouched() {
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;

        let home = TempHome::new();
        let active = bot(1);
        let store = open_memory(&home, &active);
        store
            .append_entry(&active, draft(MemoryCategory::Rules, "initial rule"))
            .expect("initial");
        let dir = memory_dir(&home, &active);

        // Shard directory symlink pointing outside the memory namespace.
        let outside_dir = home.path().join("outside-shards");
        fs::create_dir_all(&outside_dir).expect("outside dir");
        let outside_rules = outside_dir.join("leak.md");
        let valid_rule_line = "- [R-0099] outside entry <!-- agos-memory-meta: {\"schema_version\":1,\"id\":\"R-0099\",\"date\":\"2027-01-01\",\"status\":\"active\",\"scope\":\"global\",\"origin\":\"extract\",\"src\":[\"thread:thr_1/turn:turn_1\"],\"confirmed\":[\"user:msg_1\"],\"replaces\":null,\"supersedes\":null,\"by\":null,\"tags\":[],\"expires\":null,\"pinned\":false,\"user\":false,\"title\":\"\"} -->\n";
        fs::write(&outside_rules, valid_rule_line).expect("outside rule file");
        symlink(&outside_dir, dir.join("rules")).expect("symlink rules dir");
        let reopened = open_memory(&home, &active);
        let diagnostics = reopened.diagnostics(&active).expect("diagnostics");
        assert!(
            diagnostics
                .iter()
                .any(|diag| diag.kind == "symlink_skipped")
        );
        assert!(reopened.read_entry(&active, "R-0099").is_err());
        assert!(
            reopened
                .list_entries(&active, &EntryListQuery::default())
                .expect("list")
                .iter()
                .all(|entry| entry.id != "R-0099")
        );
        let error = reopened
            .apply_staged_text(
                &active,
                MemoryOrigin::User,
                vec![(
                    MemoryPath::parse("rules/leak.md").expect("shard path"),
                    b"overwrite attempt".to_vec(),
                )],
            )
            .expect_err("symlinked shard directory must fail");
        assert!(matches!(error, MemoryError::InvalidPath(_)));
        assert_eq!(
            read_text(&outside_rules),
            valid_rule_line,
            "outside file must not be modified"
        );
        fs::remove_file(dir.join("rules")).expect("remove symlink");

        // File symlink (`facts.md` -> outside file) is skipped on load and
        // rejected for writes; outside content stays unchanged.
        let outside_facts = home.path().join("outside-facts.md");
        fs::write(&outside_facts, "outside facts bytes").expect("outside facts");
        symlink(&outside_facts, dir.join("facts.md")).expect("symlink facts file");
        let reopened = open_memory(&home, &active);
        let diagnostics = reopened.diagnostics(&active).expect("diagnostics");
        assert!(
            diagnostics
                .iter()
                .any(|diag| diag.kind == "entry_file_corrupt"
                    && diag.logical_path.as_deref() == Some("facts.md"))
        );
        assert!(
            reopened
                .append_entry(&active, draft(MemoryCategory::Facts, "blocked"))
                .is_err()
        );
        assert_eq!(
            read_text(&outside_facts),
            "outside facts bytes",
            "outside symlink target must not be modified"
        );
        fs::remove_file(dir.join("facts.md")).expect("remove symlink");

        // Journal file symlink is rejected for append and untouched.
        let journal_dir = dir.join("journal");
        fs::create_dir_all(&journal_dir).expect("journal dir");
        let outside_journal = home.path().join("outside-journal.jsonl");
        fs::write(&outside_journal, "outside journal bytes").expect("outside journal");
        symlink(&outside_journal, journal_dir.join("2027-01-03.jsonl")).expect("symlink journal");
        let reopened = open_memory(&home, &active);
        // Journal day loading is lazy: the symlink is detected when the date
        // is queried (or appended), not on open.
        let _ = reopened
            .search_journal(
                &active,
                &JournalQuery {
                    date: Some("2027-01-03".to_owned()),
                    ..Default::default()
                },
            )
            .expect("lazy journal query");
        assert!(
            reopened
                .diagnostics(&active)
                .expect("diagnostics")
                .iter()
                .any(|diag| diag.kind == "journal_file_corrupt")
        );
        let error = reopened
            .append_journal(
                &active,
                journal_record("J-0001", "2027-01-03", "thr_1", "turn_1", "blocked"),
            )
            .expect_err("symlinked journal must fail");
        assert!(matches!(error, MemoryError::InvalidPath(_)));
        assert_eq!(
            read_text(&outside_journal),
            "outside journal bytes",
            "outside journal target must not be modified"
        );
    }
}

#[test]
fn journal_basic_append_search_and_read_are_persistent() {
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    let record = journal_record(
        "J-0001",
        "2027-01-01",
        "thr_1",
        "turn_1",
        "Discussed ratio style",
    );
    let outcome = store
        .append_journal(&active, record.clone())
        .expect("append journal");
    assert!(matches!(
        outcome,
        agos_bot::memory::JournalAppend::Appended { ref date, line: 1, ref id }
            if date == "2027-01-01" && id == "J-0001"
    ));
    let path = memory_dir(&home, &active)
        .join("journal")
        .join("2027-01-01.jsonl");
    let first_text = read_text(&path);
    assert!(first_text.ends_with('\n'));
    assert_eq!(first_text.lines().count(), 1);

    let duplicate = journal_record(
        "J-0002",
        "2027-01-01",
        "thr_1",
        "turn_1",
        "different summary",
    );
    let outcome = store
        .append_journal(&active, duplicate)
        .expect("duplicate append");
    assert!(matches!(
        outcome,
        agos_bot::memory::JournalAppend::Existing { line: 1, ref id, .. } if id == "J-0001"
    ));
    assert_eq!(
        read_text(&path),
        first_text,
        "journal is append-only and idempotent"
    );

    let second = journal_record(
        "J-0003",
        "2027-01-01",
        "thr_2",
        "turn_2",
        "Discussed deployment",
    );
    store.append_journal(&active, second).expect("second");
    let second_text = read_text(&path);
    assert!(second_text.starts_with(&first_text));
    assert_eq!(second_text.lines().count(), 2);

    let day2 = journal_record(
        "J-0004",
        "2027-01-02",
        "thr_3",
        "turn_3",
        "Discussed travel planning",
    );
    store.append_journal(&active, day2).expect("day2");
    assert!(
        memory_dir(&home, &active)
            .join("journal")
            .join("2027-01-02.jsonl")
            .is_file()
    );

    let reopened = open_memory(&home, &active);
    let query = agos_bot::memory::JournalQuery {
        date: Some("2027-01-01".to_owned()),
        ..Default::default()
    };
    let hits = reopened.search_journal(&active, &query).expect("search");
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[0].logical_path, "journal/2027-01-01.jsonl");
    assert_eq!(hits[0].line, 1);
    assert_eq!(hits[1].line, 2);
    let by_keyword = agos_bot::memory::JournalQuery {
        keyword: Some("deployment".to_owned()),
        ..Default::default()
    };
    let hits = reopened
        .search_journal(&active, &by_keyword)
        .expect("keyword");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].turn_id, "turn_2");
    let by_thread = agos_bot::memory::JournalQuery {
        thread_id: Some("thr_3".to_owned()),
        ..Default::default()
    };
    let hits = reopened
        .search_journal(&active, &by_thread)
        .expect("thread");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].date, "2027-01-02");
    let range = agos_bot::memory::JournalQuery {
        date_from: Some("2027-01-02".to_owned()),
        date_to: Some("2027-01-02".to_owned()),
        ..Default::default()
    };
    let hits = reopened.search_journal(&active, &range).expect("range");
    assert_eq!(hits.len(), 1);

    let read_query = agos_bot::memory::JournalQuery {
        date: Some("2027-01-01".to_owned()),
        ..Default::default()
    };
    let records = reopened
        .read_journal(&active, &read_query, Some(2))
        .expect("read line");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].record.id, "J-0003");
    assert_eq!(records[0].logical_path, "journal/2027-01-01.jsonl");
    assert_eq!(records[0].line, 2);
    let records = reopened
        .read_journal(&active, &read_query, None)
        .expect("read day");
    assert_eq!(records.len(), 2);
}
