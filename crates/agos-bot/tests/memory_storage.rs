//! Storage invariants: single writer, atomic writes, text-only enforcement,
//! user/pinned protection, journal append-only/recovery, state/index rebuild,
//! and direct-file source-of-truth behavior.
//!
//! Spec: docs/architecture/memory-store.md, docs/architecture/persistence.md

mod memory_common;

use std::fs;
use std::io::Write;
use std::sync::{Arc, Barrier};

use agos_bot::memory::{
    EntryListQuery, EntrySearchQuery, JournalAppend, JournalQuery, MemoryCategory, MemoryConfig,
    MemoryError, MemoryOrigin, MemoryPath, MemoryStatus, parse_entries_file,
};
use memory_common::{
    TempHome, bot, draft, journal_record, memory_dir, open_memory, open_store, read_text,
    sample_entry, temp_files,
};

#[test]
fn inv_mem_3_single_writer_serializes_concurrent_appends_without_corruption() {
    // INV-MEM-3: all writes go through the memory module's per-Bot single
    // writer; concurrent writers get unique monotonic IDs and intact files.
    let home = TempHome::new();
    let active = bot(1);
    let store = memory_common::arc_store(&home, &active);
    let threads = 8_usize;
    let per_thread = 10_usize;
    let barrier = Arc::new(Barrier::new(threads));
    let mut handles = Vec::new();
    for worker in 0..threads {
        let store = Arc::clone(&store);
        let active = active.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            let mut ids = Vec::new();
            for index in 0..per_thread {
                let entry = store
                    .append_entry(
                        &active,
                        draft(
                            MemoryCategory::Rules,
                            format!("worker {worker} entry {index}"),
                        ),
                    )
                    .expect("concurrent append");
                ids.push(entry.id);
            }
            ids
        }));
    }
    let mut ids = Vec::new();
    for handle in handles {
        ids.extend(handle.join().expect("join writer"));
    }
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), threads * per_thread);
    assert_eq!(ids[0].to_canonical_string(), "R-0001");
    assert_eq!(
        ids[ids.len() - 1].to_canonical_string(),
        format!("R-{:04}", threads * per_thread)
    );

    let dir = memory_dir(&home, &active);
    let text = read_text(&dir.join("rules.md"));
    let parsed = parse_entries_file(
        &MemoryPath::parse("rules.md").expect("path"),
        &text,
        &MemoryConfig::default(),
    );
    assert!(parsed.diagnostics.is_empty());
    assert_eq!(parsed.entries.len(), threads * per_thread);
    assert!(temp_files(&dir).is_empty());
    let reopened = open_memory(&home, &active);
    let listed = reopened
        .list_entries(&active, &EntryListQuery::default())
        .expect("list");
    assert_eq!(listed.len(), threads * per_thread);
    assert_eq!(
        reopened
            .state_snapshot(&active)
            .expect("state")
            .next_ids
            .rules,
        81
    );

    // Concurrent journal appends also serialize without interleaving/corruption.
    let barrier = Arc::new(Barrier::new(threads));
    let mut journal_handles = Vec::new();
    for worker in 0..threads {
        let store = Arc::clone(&store);
        let active = active.clone();
        let barrier = Arc::clone(&barrier);
        journal_handles.push(std::thread::spawn(move || {
            barrier.wait();
            for index in 0..4 {
                let thread_id = format!("thr_{worker}_{index}");
                let turn_id = format!("turn_{worker}_{index}");
                store
                    .append_journal(
                        &active,
                        journal_record(
                            "J-shared",
                            "2027-01-01",
                            &thread_id,
                            &turn_id,
                            "concurrent",
                        ),
                    )
                    .or_else(|_| {
                        store.append_journal(
                            &active,
                            journal_record(
                                &format!("J-{worker}-{index}"),
                                "2027-01-01",
                                &thread_id,
                                &turn_id,
                                "concurrent",
                            ),
                        )
                    })
                    .expect("journal append");
            }
        }));
    }
    for handle in journal_handles {
        handle.join().expect("join journal writer");
    }
    let reopened = open_memory(&home, &active);
    let hits = reopened
        .search_journal(
            &active,
            &JournalQuery {
                date: Some("2027-01-01".to_owned()),
                limit: Some(200),
                ..Default::default()
            },
        )
        .expect("search journal");
    assert_eq!(hits.len(), threads * 4);
    assert!(temp_files(&dir).is_empty());
}

#[test]
fn journal_corrupt_file_is_quarantined_not_silently_overwritten() {
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    store
        .append_journal(
            &active,
            journal_record("J-0001", "2027-01-01", "thr_1", "turn_1", "healthy"),
        )
        .expect("healthy journal");
    let dir = memory_dir(&home, &active);
    let journal_dir = dir.join("journal");
    fs::write(journal_dir.join("2027-01-02.jsonl"), [0xFF_u8, 0x00, 0xFE])
        .expect("corrupt journal file");
    let reopened = open_memory(&home, &active);
    // Journal loading is lazy; accessing the corrupt date diagnoses and
    // quarantines it without breaking open or other days.
    let _ = reopened
        .read_journal(
            &active,
            &JournalQuery {
                date: Some("2027-01-02".to_owned()),
                ..Default::default()
            },
            None,
        )
        .expect("lazy journal read");
    let diagnostics = reopened.diagnostics(&active).expect("diagnostics");
    assert!(
        diagnostics
            .iter()
            .any(|diag| diag.kind == "journal_file_corrupt"
                && diag.logical_path.as_deref() == Some("journal/2027-01-02.jsonl"))
    );
    assert!(journal_dir.join("2027-01-02.jsonl.corrupt").is_file());
    assert!(!journal_dir.join("2027-01-02.jsonl").exists());
    // Existing healthy journal remains readable; appending on the corrupt date
    // creates a fresh append-only file while the corrupt backup is preserved.
    let hits = reopened
        .search_journal(&active, &JournalQuery::default())
        .expect("search");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].date, "2027-01-01");
    let outcome = reopened
        .append_journal(
            &active,
            journal_record("J-0002", "2027-01-02", "thr_2", "turn_2", "new day"),
        )
        .expect("append fresh day");
    assert!(matches!(outcome, JournalAppend::Appended { line: 1, .. }));
    assert_eq!(
        fs::read(journal_dir.join("2027-01-02.jsonl.corrupt")).expect("backup"),
        vec![0xFF, 0x00, 0xFE]
    );
    assert!(read_text(&journal_dir.join("2027-01-02.jsonl")).contains("new day"));
}

#[test]
fn inv_mem_5_atomic_write_failure_preserves_old_files_and_cleans_temp_files() {
    // INV-MEM-5: writes stage temp files in the same directory, fsync, and
    // rename; failures keep old files intact and leave no temp files behind.
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    let first = store
        .append_entry(&active, draft(MemoryCategory::Rules, "old content"))
        .expect("first");
    let dir = memory_dir(&home, &active);
    let rules_path = dir.join("rules.md");
    let old_bytes = fs::read(&rules_path).expect("read old rules");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&dir)
                .expect("dir metadata")
                .permissions()
                .mode()
                & 0o777,
            0o700,
            "memory dir permissions"
        );
        assert_eq!(
            fs::metadata(&rules_path)
                .expect("file metadata")
                .permissions()
                .mode()
                & 0o777,
            0o600,
            "memory file permissions"
        );
    }

    // Failure during atomic write (read-only memory dir) preserves old file;
    // permission-dependent assertion is skipped when running as root-like uid.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let old_permissions = fs::metadata(&dir).expect("metadata").permissions();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o500)).expect("make dir readonly");
        let probe = dir.join("readonly-probe");
        let root_like = fs::write(&probe, b"x").is_ok();
        if root_like {
            let _ = fs::remove_file(&probe);
            fs::set_permissions(&dir, old_permissions).expect("restore dir permissions");
        } else {
            let result = store.append_entry(&active, draft(MemoryCategory::Rules, "new content"));
            assert!(matches!(result, Err(MemoryError::Io { .. })));
            fs::set_permissions(&dir, old_permissions).expect("restore dir permissions");
            assert_eq!(
                fs::read(&rules_path).expect("read after failure"),
                old_bytes
            );
            assert!(temp_files(&dir).is_empty());
            assert_eq!(
                store
                    .read_entry(&active, "R-0001")
                    .expect("old entry")
                    .entry
                    .body,
                "old content"
            );
        }
    }

    // Multi-file staged write: validation failure leaves every old file intact
    // and cleans up already staged temp files.
    store
        .append_entry(&active, draft(MemoryCategory::Facts, "old fact"))
        .expect("fact");
    let facts_path = dir.join("facts.md");
    let old_facts = fs::read(&facts_path).expect("read old facts");
    let error = store
        .apply_staged_text(
            &active,
            MemoryOrigin::Tidy,
            vec![
                (
                    MemoryPath::parse("rules.md").expect("path"),
                    b"- [R-0001] replaced <!-- agos-memory-meta: {\"schema_version\":1,\"id\":\"R-0001\",\"date\":\"2027-01-01\",\"status\":\"active\",\"scope\":\"global\",\"origin\":\"extract\",\"src\":[\"thread:thr_1/turn:turn_1\"],\"confirmed\":[\"user:msg_1\"],\"replaces\":null,\"supersedes\":null,\"by\":null,\"tags\":[],\"expires\":null,\"pinned\":false,\"user\":false,\"title\":\"\"} -->\n".to_vec(),
                ),
                (
                    MemoryPath::Shard {
                        category: MemoryCategory::Facts,
                        name: "../escape".to_owned(),
                    },
                    b"anything".to_vec(),
                ),
            ],
        )
        .expect_err("invalid staged path fails");
    assert!(matches!(
        error,
        MemoryError::InvalidPath(_) | MemoryError::StagedWrite(_)
    ));
    assert_eq!(fs::read(&rules_path).expect("rules intact"), old_bytes);
    assert_eq!(fs::read(&facts_path).expect("facts intact"), old_facts);
    assert!(temp_files(&dir).is_empty());
    assert_eq!(
        store
            .read_entry(&active, "R-0001")
            .expect("still old")
            .entry
            .body,
        "old content"
    );

    // Successful multi-file staged rewrite is atomic and leaves no temp files.
    let new_rules = "- [R-0001] replaced atomically <!-- agos-memory-meta: {\"schema_version\":1,\"id\":\"R-0001\",\"date\":\"2027-01-01\",\"status\":\"active\",\"scope\":\"global\",\"origin\":\"extract\",\"src\":[\"thread:thr_1/turn:turn_1\"],\"confirmed\":[\"user:msg_1\"],\"replaces\":null,\"supersedes\":null,\"by\":null,\"tags\":[],\"expires\":null,\"pinned\":false,\"user\":false,\"title\":\"\"} -->\n";
    let new_facts = "- [F-0001] new fact <!-- agos-memory-meta: {\"schema_version\":1,\"id\":\"F-0001\",\"date\":\"2027-01-01\",\"status\":\"active\",\"scope\":\"global\",\"origin\":\"extract\",\"src\":[\"thread:thr_1/turn:turn_1\"],\"confirmed\":[\"user:msg_1\"],\"replaces\":null,\"supersedes\":null,\"by\":null,\"tags\":[],\"expires\":null,\"pinned\":false,\"user\":false,\"title\":\"\"} -->\n";
    store
        .apply_staged_text(
            &active,
            MemoryOrigin::Tidy,
            vec![
                (
                    MemoryPath::parse("rules.md").expect("path"),
                    new_rules.as_bytes().to_vec(),
                ),
                (
                    MemoryPath::parse("facts.md").expect("path"),
                    new_facts.as_bytes().to_vec(),
                ),
            ],
        )
        .expect("staged apply");
    assert_eq!(
        store
            .read_entry(&active, "R-0001")
            .expect("new rule")
            .entry
            .body,
        "replaced atomically"
    );
    assert_eq!(
        store
            .read_entry(&active, "F-0001")
            .expect("new fact")
            .entry
            .body,
        "new fact"
    );
    assert!(temp_files(&dir).is_empty());

    // Entry update/delete also leave no temp files and valid UTF-8 files.
    let mut updated = store
        .read_entry(&active, &first.id.to_canonical_string())
        .expect("entry")
        .entry;
    updated.body = "updated body".to_owned();
    store
        .update_entry(&active, MemoryOrigin::User, updated)
        .expect("update");
    assert!(temp_files(&dir).is_empty());
    let text = read_text(&rules_path);
    assert!(text.contains("updated body"));
    assert!(std::str::from_utf8(&fs::read(&rules_path).expect("bytes")).is_ok());
}

#[test]
fn inv_mem_4_text_only_rejects_binary_control_and_invalid_utf8() {
    // INV-MEM-4: only UTF-8 text is accepted; binary, NUL/control bytes, and
    // invalid UTF-8 are rejected without modifying existing files.
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    store
        .append_entry(&active, draft(MemoryCategory::Rules, "safe text"))
        .expect("append");
    let dir = memory_dir(&home, &active);
    let rules_path = dir.join("rules.md");
    let old_bytes = fs::read(&rules_path).expect("old rules");

    for (bytes, expected_code) in [
        (vec![0xFF, 0xFE, 0x00], "memory_invalid_text"),
        (
            b"valid prefix\0binary suffix".to_vec(),
            "memory_invalid_text",
        ),
        (b"control \x07 byte".to_vec(), "memory_invalid_text"),
    ] {
        let error = store
            .apply_staged_text(
                &active,
                MemoryOrigin::User,
                vec![(MemoryPath::parse("rules.md").expect("path"), bytes)],
            )
            .expect_err("binary rejected");
        assert_eq!(error.code(), expected_code);
        assert!(matches!(
            error,
            MemoryError::InvalidUtf8 | MemoryError::BinaryContent
        ));
        assert_eq!(fs::read(&rules_path).expect("rules intact"), old_bytes);
        assert!(temp_files(&dir).is_empty());
    }

    // Entry and journal APIs reject control/binary content too.
    assert!(matches!(
        store.append_entry(&active, draft(MemoryCategory::Rules, "bad\u{0000}body")),
        Err(MemoryError::BinaryContent)
    ));
    let mut bad_journal = journal_record("J-bad", "2027-01-01", "thr_1", "turn_1", "ok");
    bad_journal.summary = "bad\u{0000}summary".to_owned();
    assert!(matches!(
        store.append_journal(&active, bad_journal),
        Err(MemoryError::BinaryContent)
    ));
    assert!(!dir.join("journal").join("2027-01-01.jsonl").exists());

    // A pre-existing corrupt (non-UTF8) source file is diagnosed and
    // quarantined (never silently overwritten) and does not crash open.
    fs::write(dir.join("facts.md"), [0xFF_u8, 0xFE, 0x00]).expect("write corrupt facts");
    fs::write(
        dir.join("knowledge.md"),
        "## [K-0001]\n<!-- agos-memory-meta: {\"schema_version\":1,\"id\":\"K-0001\",\"date\":\"2027-01-01\",\"status\":\"active\",\"scope\":\"global\",\"origin\":\"extract\",\"src\":[\"thread:thr_1/turn:turn_1\"],\"confirmed\":[\"user:msg_1\"],\"replaces\":null,\"supersedes\":null,\"by\":null,\"tags\":[],\"expires\":null,\"pinned\":false,\"user\":false,\"title\":\"\"} -->\nvalid knowledge\n",
    )
    .expect("write knowledge");
    let reopened = open_memory(&home, &active);
    let diagnostics = reopened.diagnostics(&active).expect("diagnostics");
    assert!(
        diagnostics
            .iter()
            .any(|diag| diag.kind == "entry_file_corrupt"
                && diag.logical_path.as_deref() == Some("facts.md"))
    );
    assert!(dir.join("facts.md.corrupt").is_file());
    assert!(!dir.join("facts.md").exists());
    // Healthy files still load, and new writes to facts create a fresh file.
    assert_eq!(
        reopened
            .read_entry(&active, "R-0001")
            .expect("rule")
            .entry
            .body,
        "safe text"
    );
    assert_eq!(
        reopened
            .read_entry(&active, "K-0001")
            .expect("knowledge")
            .entry
            .body,
        "valid knowledge"
    );
    let new_fact = reopened
        .append_entry(&active, draft(MemoryCategory::Facts, "fresh fact"))
        .expect("append fresh fact");
    assert_eq!(new_fact.id.to_canonical_string(), "F-0001");
    // Old corrupt bytes are preserved in the quarantine backup, not silently lost.
    assert_eq!(
        fs::read(dir.join("facts.md.corrupt")).expect("quarantine backup"),
        vec![0xFF, 0xFE, 0x00]
    );
}

#[test]
fn inv_mem_8_user_and_pinned_entries_are_protected_from_automatic_mutations() {
    // INV-MEM-8: user-authored/pinned entries must not be overwritten or
    // deleted by automatic extract/tidy flows, including staged rewrites.
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    let user_entry = store
        .append_entry(
            &active,
            draft(MemoryCategory::Rules, "user rule").with_origin(MemoryOrigin::User),
        )
        .expect("user entry");
    assert!(user_entry.user);
    let pinned_entry = store
        .append_entry(
            &active,
            draft(MemoryCategory::Facts, "pinned fact").pinned(),
        )
        .expect("pinned entry");
    assert!(pinned_entry.pinned);
    let auto_entry = store
        .append_entry(&active, draft(MemoryCategory::Rules, "auto rule"))
        .expect("auto entry");

    for actor in [MemoryOrigin::Extract, MemoryOrigin::Tidy] {
        for protected in [&user_entry, &pinned_entry] {
            let mut changed = protected.clone();
            changed.body = "overwritten by automatic flow".to_owned();
            let error = store
                .update_entry(&active, actor, changed)
                .expect_err("protected update rejected");
            assert!(matches!(error, MemoryError::ProtectedEntry(_)));
            let error = store
                .delete_entry(&active, actor, protected.id)
                .expect_err("protected delete rejected");
            assert!(matches!(error, MemoryError::ProtectedEntry(_)));
        }
        // Automatic flow cannot add user/pinned markers to a non-protected entry.
        let mut pinned_by_auto = auto_entry.clone();
        pinned_by_auto.pinned = true;
        assert!(matches!(
            store.update_entry(&active, actor, pinned_by_auto),
            Err(MemoryError::ProtectedEntry(_))
        ));
    }

    // Staged automatic flow cannot change or remove protected entries.
    let dir = memory_dir(&home, &active);
    let rules_text = read_text(&dir.join("rules.md"));
    let changed_rules = rules_text.replace("user rule", "auto overwritten");
    let error = store
        .apply_staged_text(
            &active,
            MemoryOrigin::Tidy,
            vec![(
                MemoryPath::parse("rules.md").expect("path"),
                changed_rules.into_bytes(),
            )],
        )
        .expect_err("staged rewrite must preserve protected entry");
    assert!(matches!(error, MemoryError::ProtectedEntry(_)));
    assert_eq!(read_text(&dir.join("rules.md")), rules_text);

    let facts_text = read_text(&dir.join("facts.md"));
    let error = store
        .apply_staged_text(
            &active,
            MemoryOrigin::Tidy,
            vec![(
                MemoryPath::parse("facts.md").expect("path"),
                String::new().into_bytes(),
            )],
        )
        .expect_err("staged deletion must preserve pinned entry");
    assert!(matches!(error, MemoryError::ProtectedEntry(_)));
    assert_eq!(read_text(&dir.join("facts.md")), facts_text);

    // Non-protected entries may be updated by automatic flows but must retain
    // provenance/confirmation references.
    let mut auto_update = auto_entry.clone();
    auto_update.body = "auto updated".to_owned();
    auto_update.src = vec!["thread:other/turn:other".to_owned()];
    assert!(matches!(
        store.update_entry(&active, MemoryOrigin::Extract, auto_update),
        Err(MemoryError::ProvenanceLoss(_))
    ));
    let mut auto_update = auto_entry.clone();
    auto_update.body = "auto updated".to_owned();
    let updated = store
        .update_entry(&active, MemoryOrigin::Extract, auto_update)
        .expect("auto update");
    assert_eq!(updated.body, "auto updated");
    assert_eq!(updated.src, auto_entry.src);
    assert_eq!(updated.confirmed, auto_entry.confirmed);

    // User explicit mutation/delete remains allowed for protected entries.
    let mut user_changed = user_entry.clone();
    user_changed.body = "user edited".to_owned();
    let changed = store
        .update_entry(&active, MemoryOrigin::User, user_changed)
        .expect("user update");
    assert_eq!(changed.body, "user edited");
    let deleted = store
        .delete_entry(&active, MemoryOrigin::User, pinned_entry.id)
        .expect("user delete");
    assert_eq!(deleted.id, pinned_entry.id);
    assert_eq!(
        store
            .read_entry(&active, "R-0001")
            .expect("user rule")
            .entry
            .body,
        "user edited"
    );
}

#[test]
#[allow(clippy::field_reassign_with_default)]
fn journal_append_only_idempotent_truncated_lines_and_long_term_retention() {
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    let first = journal_record("J-0001", "2027-01-01", "thr_1", "turn_1", "first summary");
    let outcome = store
        .append_journal(&active, first.clone())
        .expect("append");
    assert!(matches!(outcome, JournalAppend::Appended { line: 1, .. }));
    let dir = memory_dir(&home, &active);
    let journal_dir = dir.join("journal");
    let day_path = journal_dir.join("2027-01-01.jsonl");
    let original_bytes = fs::read(&day_path).expect("read journal");
    let original_text = String::from_utf8(original_bytes.clone()).expect("utf8 journal");

    // Idempotent same (thread_id, turn_id), second attempt leaves file unchanged.
    let retry = journal_record(
        "J-retry",
        "2027-01-01",
        "thr_1",
        "turn_1",
        "changed summary",
    );
    let outcome = store.append_journal(&active, retry).expect("retry");
    assert!(
        matches!(outcome, JournalAppend::Existing { date, line: 1, id } if date == "2027-01-01" && id == "J-0001")
    );
    assert_eq!(fs::read(&day_path).expect("journal bytes"), original_bytes);

    // Append-only prefix is preserved as the day grows.
    let second = journal_record("J-0002", "2027-01-01", "thr_2", "turn_2", "second summary");
    store.append_journal(&active, second).expect("second");
    let grown = read_text(&day_path);
    assert!(grown.starts_with(&original_text));
    assert_eq!(grown.lines().count(), 2);

    // Simulate a crash-truncated trailing line (no newline) plus a bad middle
    // line; open diagnoses/skips them and keeps good records.
    {
        let mut file = fs::OpenOptions::new()
            .append(true)
            .open(&day_path)
            .expect("open journal append");
        file.write_all(b"{\"schema_version\":1,\"id\":\"J-partial\"")
            .expect("write partial tail");
    }
    let reopened = open_memory(&home, &active);
    let hits = reopened
        .search_journal(
            &active,
            &JournalQuery {
                date: Some("2027-01-01".to_owned()),
                ..Default::default()
            },
        )
        .expect("search");
    assert_eq!(hits.len(), 2);
    let diagnostics = reopened.diagnostics(&active).expect("diagnostics");
    assert!(
        diagnostics
            .iter()
            .any(|diag| diag.kind == "journal_bad_line" && diag.line == Some(3))
    );

    // Appending after a truncated tail inserts a newline separator before the
    // new record; the old partial bytes remain in the append-only file.
    let third = journal_record("J-0003", "2027-01-01", "thr_3", "turn_3", "third summary");
    let outcome = reopened
        .append_journal(&active, third)
        .expect("append after tail");
    assert!(matches!(outcome, JournalAppend::Appended { line: 4, .. }));
    let repaired_text = read_text(&day_path);
    assert!(repaired_text.contains("{\"schema_version\":1,\"id\":\"J-partial\""));
    assert!(repaired_text.lines().count() >= 4);
    let reopened = open_memory(&home, &active);
    let hits = reopened
        .search_journal(
            &active,
            &JournalQuery {
                date: Some("2027-01-01".to_owned()),
                ..Default::default()
            },
        )
        .expect("search after repair");
    assert_eq!(hits.len(), 3);
    assert!(hits.iter().any(|hit| hit.turn_id == "turn_3"));

    // Long-term retention: many daily journal files stay readable; nothing
    // rewrites/deletes old journal files.
    for day in 2..=5 {
        let date = format!("2027-01-0{day}");
        let record = journal_record(
            &format!("J-day-{day}"),
            &date,
            &format!("thr_day_{day}"),
            &format!("turn_day_{day}"),
            "daily summary",
        );
        reopened
            .append_journal(&active, record)
            .expect("daily append");
    }
    let reopened = open_memory(&home, &active);
    let all = reopened
        .search_journal(
            &active,
            &JournalQuery {
                limit: Some(50),
                ..Default::default()
            },
        )
        .expect("all journal");
    assert_eq!(all.len(), 7);
    for day in 1..=5 {
        assert!(journal_dir.join(format!("2027-01-0{day}.jsonl")).is_file());
    }
    assert_eq!(
        reopened
            .search_journal(
                &active,
                &JournalQuery {
                    date_from: Some("2027-01-03".to_owned()),
                    date_to: Some("2027-01-04".to_owned()),
                    ..Default::default()
                }
            )
            .expect("range")
            .len(),
        2
    );

    // Journal validation: required fields, schema version, date, bot id,
    // source ref format, and summary size.
    let mut bad = journal_record("J-bad-date", "2027-02-30", "t", "u", "s");
    assert!(matches!(
        store.append_journal(&active, bad),
        Err(MemoryError::InvalidJournal(_))
    ));
    bad = journal_record("J-bad-schema", "2027-01-06", "t", "u", "s");
    bad.schema_version = 2;
    assert!(matches!(
        store.append_journal(&active, bad),
        Err(MemoryError::InvalidJournal(_))
    ));
    bad = journal_record("J-bad-ref", "2027-01-06", "t", "u", "s");
    bad.source_refs = vec!["not-a-ref".to_owned()];
    assert!(matches!(
        store.append_journal(&active, bad),
        Err(MemoryError::InvalidJournal(_))
    ));
    bad = journal_record("J-wrong-bot", "2027-01-06", "t", "u", "s");
    bad.bot_id = Some(memory_common::bot_id(2).to_string());
    assert!(matches!(
        store.append_journal(&active, bad),
        Err(MemoryError::InvalidJournal(_))
    ));
    let mut short = MemoryConfig::default();
    short.max_entry_chars = 4;
    let tiny_store = open_store(&home, &bot(9), short);
    let long_summary = journal_record("J-long", "2027-01-01", "t", "u", "summary too long");
    assert!(matches!(
        tiny_store.append_journal(&bot(9), long_summary),
        Err(MemoryError::TooLarge(_))
    ));
    assert!(matches!(
        JournalQuery {
            date_from: Some("2027-01-05".to_owned()),
            date_to: Some("2027-01-01".to_owned()),
            ..Default::default()
        }
        .validate(),
        Err(MemoryError::InvalidJournal(_))
    ));
}

#[test]
fn state_and_index_corruption_rebuild_without_losing_memory_files() {
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    store
        .append_entry(&active, draft(MemoryCategory::Rules, "rule one"))
        .expect("r1");
    store
        .append_entry(&active, draft(MemoryCategory::Rules, "rule two"))
        .expect("r2");
    store
        .append_journal(
            &active,
            journal_record("J-0001", "2027-01-01", "thr_1", "turn_1", "journal one"),
        )
        .expect("journal");
    let dir = memory_dir(&home, &active);
    assert!(dir.join("state.json").is_file());
    let state_text = read_text(&dir.join("state.json"));
    assert!(state_text.contains("\"schema_version\": 1"));
    assert!(state_text.contains("\"rules\": 3"));

    // Preserve valid pending/tidy/watermark base fields across normal reopen.
    let mut state_value: serde_json::Value = serde_json::from_str(&state_text).expect("state json");
    state_value["pending"] = serde_json::json!([
        {"kind": "turn_summary", "thread_id": "thr_9", "turn_id": "turn_9", "attempts": 2}
    ]);
    state_value["tidy"]["watermark_date"] = serde_json::json!("2026-12-31");
    state_value["tidy"]["prompt_version"] = serde_json::json!("v1");
    fs::write(
        dir.join("state.json"),
        serde_json::to_string_pretty(&state_value).expect("serialize"),
    )
    .expect("write state");
    let reopened = open_memory(&home, &active);
    assert_eq!(reopened.diagnostics(&active).expect("diag").len(), 0);
    let snapshot = reopened.state_snapshot(&active).expect("state");
    assert_eq!(snapshot.pending.len(), 1);
    assert_eq!(snapshot.pending[0].thread_id, "thr_9");
    assert_eq!(snapshot.tidy.watermark_date.as_deref(), Some("2026-12-31"));
    assert_eq!(snapshot.tidy.prompt_version.as_deref(), Some("v1"));

    // Corrupt state + corrupt derived index: reopen quarantines state, rebuilds
    // counters from entries, rebuilds index, and keeps entries/journal intact.
    fs::write(dir.join("state.json"), "{not-json").expect("corrupt state");
    fs::write(dir.join("index").join("entries.jsonl"), "junk\n").expect("corrupt index");
    fs::remove_file(dir.join("index").join("manifest.json")).expect("remove manifest");
    let reopened = open_memory(&home, &active);
    let diagnostics = reopened.diagnostics(&active).expect("diagnostics");
    assert!(diagnostics.iter().any(|diag| diag.kind == "state_corrupt"));
    assert!(diagnostics.iter().any(|diag| diag.kind == "index_rebuilt"));
    assert!(dir.join("state.json.corrupt").is_file());
    assert!(
        reopened
            .diagnostics(&active)
            .expect("diag")
            .iter()
            .all(|diag| diag.logical_path.as_deref() != Some(dir.to_string_lossy().as_ref()))
    );
    let recovered_state = reopened.state_snapshot(&active).expect("state");
    assert_eq!(recovered_state.next_ids.rules, 3);
    let next = reopened
        .append_entry(&active, draft(MemoryCategory::Rules, "rule three"))
        .expect("append after state rebuild");
    assert_eq!(next.id.to_canonical_string(), "R-0003");
    assert_eq!(
        reopened
            .list_entries(&active, &EntryListQuery::default())
            .expect("list")
            .len(),
        3
    );
    assert_eq!(
        reopened
            .search_journal(&active, &JournalQuery::default())
            .expect("journal")
            .len(),
        1
    );
    assert!(dir.join("index").join("manifest.json").is_file());

    // Missing index directory also rebuilds on open.
    fs::remove_dir_all(dir.join("index")).expect("remove index dir");
    let reopened = open_memory(&home, &active);
    assert!(
        reopened
            .diagnostics(&active)
            .expect("diag")
            .iter()
            .any(|diag| diag.kind == "index_rebuilt")
    );
    assert!(dir.join("index").join("entries.jsonl").is_file());

    // Stale/mismatched index manifest is rebuilt from sources, not trusted.
    fs::write(
        dir.join("index").join("manifest.json"),
        "{\"schema_version\":1,\"entry_count\":999,\"journal_count\":0}\n",
    )
    .expect("write mismatched manifest");
    let reopened = open_memory(&home, &active);
    let index = reopened.index_snapshot(&active).expect("index");
    assert_eq!(index.entries.len(), 3);
    assert_eq!(index.journal.len(), 1);
}

#[test]
fn inv_persist_6_memory_files_are_source_of_truth_without_event_log() {
    // INV-PERSIST-6: memory files/journal are ordinary text files managed
    // directly by agos-bot::memory, independent of storage/event log; reopening
    // reads persisted files instead of rebuilding from any event log.
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    store
        .append_entry(&active, draft(MemoryCategory::Facts, "direct fact file"))
        .expect("entry");
    store
        .append_journal(
            &active,
            journal_record(
                "J-0001",
                "2027-01-01",
                "thr_1",
                "turn_1",
                "direct journal file",
            ),
        )
        .expect("journal");
    let dir = memory_dir(&home, &active);

    // There is no SQLite database or event log in the temporary home.
    assert!(!home.path().join("data").exists());
    assert!(!home.path().join("agos.db").exists());
    let persisted = fs::read(dir.join("facts.md")).expect("facts file exists on disk");
    assert!(
        std::str::from_utf8(&persisted)
            .expect("text")
            .contains("direct fact file")
    );
    let journal_file = dir.join("journal").join("2027-01-01.jsonl");
    assert!(journal_file.is_file());

    // Dropping the store and reopening reads the same files (no rebuild path).
    drop(store);
    let reopened = open_memory(&home, &active);
    let fact = reopened
        .read_entry(&active, "F-0001")
        .expect("persisted fact");
    assert_eq!(fact.entry.body, "direct fact file");
    let hits = reopened
        .search_journal(&active, &JournalQuery::default())
        .expect("persisted journal");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].summary, "direct journal file");
    assert_eq!(
        reopened
            .search_entries(&active, &EntrySearchQuery::new("direct fact"))
            .expect("search")
            .len(),
        1
    );
    // Deleting the derived index does not affect persisted memory files.
    fs::remove_dir_all(dir.join("index")).expect("remove derived index");
    let reopened = open_memory(&home, &active);
    assert_eq!(
        reopened
            .read_entry(&active, "F-0001")
            .expect("fact still present")
            .entry
            .body,
        "direct fact file"
    );
    // Journal day index is rebuilt lazily when that date is queried.
    assert_eq!(
        reopened
            .search_journal(&active, &JournalQuery::default())
            .expect("lazy persisted journal")
            .len(),
        1
    );
    assert!(fs::read(dir.join("facts.md")).expect("source untouched") == persisted);
    // No temporary files remain and state/index are text UTF-8 files.
    assert!(temp_files(&dir).is_empty());
    for name in [
        "state.json",
        "facts.md",
        "index/entries.jsonl",
        "index/journal/2027-01-01.jsonl",
        "index/manifest.json",
    ] {
        let bytes = fs::read(dir.join(name)).unwrap_or_else(|_| panic!("read {name}"));
        assert!(
            std::str::from_utf8(&bytes).is_ok(),
            "{name} must be UTF-8 text"
        );
    }
}

#[test]
fn entry_status_update_and_file_rewrite_keep_relations_and_line_ranges() {
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    let old = store
        .append_entry(&active, draft(MemoryCategory::Facts, "old value"))
        .expect("old");
    let mut successor = draft(MemoryCategory::Facts, "new value");
    successor.replaces = Some(old.id);
    let new = store.append_entry(&active, successor).expect("new");
    assert_eq!(new.replaces, Some(old.id));
    let mut updated_old = store.read_entry(&active, "F-0001").expect("old").entry;
    updated_old.status = MemoryStatus::Superseded;
    updated_old.by = Some(new.id);
    store
        .update_entry(&active, MemoryOrigin::User, updated_old)
        .expect("supersede");
    let reopened = open_memory(&home, &active);
    let old_detail = reopened.read_entry(&active, "F-0001").expect("old");
    assert_eq!(old_detail.entry.status, MemoryStatus::Superseded);
    assert_eq!(old_detail.entry.by, Some(new.id));
    let new_detail = reopened.read_entry(&active, "F-0002").expect("new");
    assert_eq!(new_detail.entry.replaces, Some(old.id));
    assert_eq!(new_detail.line_start, 2);
    assert_eq!(new_detail.line_end, 2);
    // User manual entry through update keeps protection.
    let mut manual = sample_entry("F-0002", MemoryCategory::Facts, "manual replacement");
    manual.origin = MemoryOrigin::User;
    manual.user = true;
    manual.replaces = Some(old.id);
    store
        .update_entry(&active, MemoryOrigin::User, manual)
        .expect("manual update");
    let reopened = open_memory(&home, &active);
    assert!(
        reopened
            .read_entry(&active, "F-0002")
            .expect("read")
            .entry
            .is_protected()
    );
}
