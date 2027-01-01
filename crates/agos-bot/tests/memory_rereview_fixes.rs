//! Regression tests for incremental re-review fixes (B1, SF1, SF2, N1-N4).
//!
//! Spec: docs/architecture/memory-store.md, docs/architecture/memory-retrieval.md

mod memory_common;

use std::fs;
use std::io::Write;

use agos_bot::memory::{
    IndexManifest, JournalAppend, JournalQuery, JournalRecord, MemoryCategory, MemoryError,
    MemoryOrigin, MemoryPath, serialize_entries_file,
};
use memory_common::{TempHome, bot, draft, journal_record, memory_dir, open_memory, read_text};

fn files_with_prefix(root: &std::path::Path, prefix: &str) -> Vec<String> {
    let mut out = Vec::new();
    fn visit(root: &std::path::Path, dir: &std::path::Path, prefix: &str, out: &mut Vec<String>) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                visit(root, &path, prefix, out);
            } else if let Ok(relative) = path.strip_prefix(root) {
                let name = relative.to_string_lossy().into_owned();
                if name.ends_with(prefix) || name.contains(&format!("{prefix}.")) {
                    out.push(name);
                }
            }
        }
    }
    visit(root, root, prefix, &mut out);
    out.sort();
    out
}

#[test]
fn journal_global_idempotency_and_record_id_uniqueness_across_dates() {
    // B1: `(thread_id, turn_id)` idempotency and record-id uniqueness are
    // global across all journal dates even though day files load lazily;
    // lookups use per-day derived key indexes and rebuild missing/corrupt ones.
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    let day1 = journal_record("J-0001", "2027-01-01", "thr_1", "turn_1", "first");
    assert!(matches!(
        store.append_journal(&active, day1).expect("day1"),
        JournalAppend::Appended { line: 1, .. }
    ));
    let dir = memory_dir(&home, &active);
    let journal_dir = dir.join("journal");
    let key1 = dir
        .join("index")
        .join("journal-keys")
        .join("2027-01-01.jsonl");
    assert!(key1.is_file());

    // Same (thread_id, turn_id) on a later date returns Existing, no write.
    let retry = journal_record("J-0002", "2027-01-02", "thr_1", "turn_1", "retry");
    let outcome = store
        .append_journal(&active, retry)
        .expect("cross-day retry");
    assert!(matches!(
        outcome,
        JournalAppend::Existing { ref date, line: 1, ref id }
            if date == "2027-01-01" && id == "J-0001"
    ));
    assert!(!journal_dir.join("2027-01-02.jsonl").exists());
    assert!(
        !dir.join("index")
            .join("journal")
            .join("2027-01-02.jsonl")
            .exists()
    );
    assert!(
        !dir.join("index")
            .join("journal-keys")
            .join("2027-01-02.jsonl")
            .exists()
    );

    // Same record id on a different date/thread is rejected without writing.
    let duplicate_id = journal_record("J-0001", "2027-01-02", "thr_9", "turn_9", "dup id");
    let error = store
        .append_journal(&active, duplicate_id)
        .expect_err("cross-date duplicate id rejected");
    assert!(matches!(error, MemoryError::InvalidJournal(_)));
    assert!(!journal_dir.join("2027-01-02.jsonl").exists());

    // Distinct key/id on date 2 succeeds.
    let day2 = journal_record("J-0003", "2027-01-02", "thr_3", "turn_3", "second day");
    let outcome = store.append_journal(&active, day2).expect("day2");
    assert!(matches!(outcome, JournalAppend::Appended { line: 1, .. }));
    assert!(journal_dir.join("2027-01-02.jsonl").is_file());
    assert!(
        dir.join("index")
            .join("journal-keys")
            .join("2027-01-02.jsonl")
            .is_file()
    );
    drop(store);

    // Deleting the derived index directory still enforces global idempotency
    // by streaming/rebuilding per-day key views from journal source files.
    fs::remove_dir_all(dir.join("index")).expect("remove index");
    let reopened = open_memory(&home, &active);
    let retry_day3 = journal_record("J-0004", "2027-01-03", "thr_1", "turn_1", "retry day3");
    let outcome = reopened
        .append_journal(&active, retry_day3)
        .expect("retry after index removal");
    assert!(matches!(
        outcome,
        JournalAppend::Existing { ref date, line: 1, ref id }
            if date == "2027-01-01" && id == "J-0001"
    ));
    assert!(!journal_dir.join("2027-01-03.jsonl").exists());

    // Corrupt per-day derived index/key files are repaired during global lookup.
    let day_index1 = dir.join("index").join("journal").join("2027-01-01.jsonl");
    fs::write(&key1, "junk\n").expect("corrupt key index");
    fs::write(&day_index1, "{bad}\n").expect("corrupt day index");
    let retry_day4 = journal_record("J-0005", "2027-01-04", "thr_1", "turn_1", "retry day4");
    let outcome = reopened
        .append_journal(&active, retry_day4)
        .expect("retry after index corruption");
    assert!(matches!(
        outcome,
        JournalAppend::Existing { ref date, ref id, .. }
            if date == "2027-01-01" && id == "J-0001"
    ));
    assert!(read_text(&key1).contains("\"kind\":\"journal_key\""));
    assert!(read_text(&day_index1).contains("\"kind\":\"journal\""));

    // Cross-date duplicate id still rejected after key index repair.
    let dup_day5 = journal_record("J-0003", "2027-01-05", "thr_5", "turn_5", "dup day2 id");
    assert!(matches!(
        reopened.append_journal(&active, dup_day5),
        Err(MemoryError::InvalidJournal(_))
    ));
    assert!(!journal_dir.join("2027-01-05.jsonl").exists());
}

#[test]
fn journal_cross_date_duplicate_files_are_diagnosed_and_deduplicated() {
    // B1: pre-existing duplicate keys/ids across journal day files produce
    // cross-date diagnostics; earlier date/line wins deterministically.
    let home = TempHome::new();
    let active = bot(1);
    let dir = memory_dir(&home, &active);
    let journal_dir = dir.join("journal");
    fs::create_dir_all(&journal_dir).expect("journal dir");
    let line_a = JournalRecord::turn_summary(
        "J-A",
        "2027-01-01",
        1,
        "thr_a",
        "turn_a",
        "first",
        "success",
    )
    .to_json_line()
    .expect("json");
    let line_b = JournalRecord::turn_summary(
        "J-B",
        "2027-01-01",
        2,
        "thr_b",
        "turn_b",
        "second",
        "success",
    )
    .to_json_line()
    .expect("json");
    let line_c = JournalRecord::turn_summary(
        "J-C",
        "2027-01-02",
        3,
        "thr_a",
        "turn_a",
        "dup turn key",
        "success",
    )
    .to_json_line()
    .expect("json");
    let line_d = JournalRecord::turn_summary(
        "J-A",
        "2027-01-02",
        4,
        "thr_c",
        "turn_c",
        "dup record id",
        "success",
    )
    .to_json_line()
    .expect("json");
    let line_e = JournalRecord::turn_summary(
        "J-E",
        "2027-01-02",
        5,
        "thr_e",
        "turn_e",
        "unique",
        "success",
    )
    .to_json_line()
    .expect("json");
    fs::write(
        journal_dir.join("2027-01-01.jsonl"),
        format!("{line_a}\n{line_b}\n"),
    )
    .expect("day1");
    fs::write(
        journal_dir.join("2027-01-02.jsonl"),
        format!("{line_c}\n{line_d}\n{line_e}\n"),
    )
    .expect("day2");

    let store = open_memory(&home, &active);
    // Lazy open: no cross-date diagnostic until the duplicate day is loaded.
    assert!(
        store
            .diagnostics(&active)
            .expect("diag")
            .iter()
            .all(|diag| diag.kind != "journal_cross_date_duplicate")
    );

    let hits2 = store
        .search_journal(
            &active,
            &JournalQuery {
                date: Some("2027-01-02".to_owned()),
                ..Default::default()
            },
        )
        .expect("day2 search");
    assert_eq!(hits2.len(), 1);
    assert_eq!(hits2[0].id, "J-E");
    let diagnostics = store.diagnostics(&active).expect("diagnostics");
    let cross: Vec<_> = diagnostics
        .iter()
        .filter(|diag| diag.kind == "journal_cross_date_duplicate")
        .collect();
    assert_eq!(cross.len(), 2);
    assert!(cross.iter().any(|diag| diag.line == Some(1)));
    assert!(cross.iter().any(|diag| diag.line == Some(2)));
    assert!(
        cross
            .iter()
            .all(|diag| diag.logical_path.as_deref() == Some("journal/2027-01-02.jsonl"))
    );

    let hits1 = store
        .search_journal(
            &active,
            &JournalQuery {
                date: Some("2027-01-01".to_owned()),
                ..Default::default()
            },
        )
        .expect("day1 search");
    assert_eq!(hits1.len(), 2);
    let all = store
        .search_journal(&active, &JournalQuery::default())
        .expect("all search");
    assert_eq!(all.len(), 3);
    assert_eq!(
        all.iter().map(|hit| hit.id.as_str()).collect::<Vec<_>>(),
        vec!["J-A", "J-B", "J-E"]
    );
}

#[test]
fn staged_prose_rewrites_do_not_accumulate_backups_and_identical_backup_is_reused() {
    // SF1: repeated staged rewrites preserving prose do not create `.bak`
    // files; dropping prose creates one backup and an identical later loss
    // reuses it rather than creating `.bak.1`.
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    store
        .append_entry(
            &active,
            draft(MemoryCategory::Knowledge, "Summary: first").with_title("Guide"),
        )
        .expect("knowledge");
    let k_flat = MemoryPath::parse("knowledge.md").expect("flat");
    let k_shard = MemoryPath::parse("knowledge/guide.md").expect("shard");
    let guide_entry = store.read_entry(&active, "K-0001").expect("entry").entry;
    let entry_line =
        serialize_entries_file(&k_shard, std::slice::from_ref(&guide_entry)).expect("serialize");
    let prose_header = "# Guide\nRead this shard first.\n\n";
    let prose_file = format!("{prose_header}{entry_line}");
    store
        .apply_staged_text(
            &active,
            MemoryOrigin::Tidy,
            vec![
                (k_flat, Vec::new()),
                (k_shard.clone(), prose_file.clone().into_bytes()),
            ],
        )
        .expect("initial prose staged write");
    let dir = memory_dir(&home, &active);
    let knowledge_dir = dir.join("knowledge");
    assert!(files_with_prefix(&knowledge_dir, ".bak").is_empty());

    // Repeated staged rewrites that keep the old prose lines verbatim do not
    // create any backups.
    for iteration in 0..3 {
        let mut updated = store.read_entry(&active, "K-0001").expect("entry").entry;
        updated.body = format!("Summary: iteration {iteration}");
        let entry_text =
            serialize_entries_file(&k_shard, std::slice::from_ref(&updated)).expect("serialize");
        let staged = format!("{prose_header}{entry_text}");
        store
            .apply_staged_text(
                &active,
                MemoryOrigin::Tidy,
                vec![(k_shard.clone(), staged.into_bytes())],
            )
            .expect("prose-preserving staged rewrite");
        assert!(
            files_with_prefix(&knowledge_dir, ".bak").is_empty(),
            "no backups expected when prose is preserved"
        );
    }
    let old_prose = read_text(&knowledge_dir.join("guide.md"));

    // Dropping prose loses diagnostic prose lines -> one backup is created.
    let canonical = serialize_entries_file(
        &k_shard,
        &[store.read_entry(&active, "K-0001").expect("entry").entry],
    )
    .expect("serialize");
    store
        .apply_staged_text(
            &active,
            MemoryOrigin::Tidy,
            vec![(k_shard.clone(), canonical.clone().into_bytes())],
        )
        .expect("drop prose staged");
    let backups = files_with_prefix(&knowledge_dir, ".bak");
    assert_eq!(backups.len(), 1);
    assert!(read_text(&knowledge_dir.join("guide.md.bak")).contains("# Guide"));

    // Restoring identical old prose and dropping it again reuses the identical
    // backup instead of creating `.bak.1`.
    fs::write(knowledge_dir.join("guide.md"), &old_prose).expect("restore prose");
    store
        .apply_staged_text(
            &active,
            MemoryOrigin::Tidy,
            vec![(k_shard, canonical.into_bytes())],
        )
        .expect("second prose drop");
    let backups = files_with_prefix(&knowledge_dir, ".bak");
    assert_eq!(backups, vec!["guide.md.bak".to_owned()]);
    assert!(
        store
            .diagnostics(&active)
            .expect("diagnostics")
            .iter()
            .any(|diag| diag.kind == "entry_backup_reused")
    );
}

#[test]
fn quarantine_cleans_manifest_and_day_indexes_and_rewrite_clears_parse_diagnostics() {
    // SF2: lazy quarantine removes the date from manifest and deletes stale
    // day/key index files; rebuild cleans orphan day indexes; successful entry
    // rewrite clears old parse diagnostics while keeping backup diagnostics.
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    store
        .append_journal(
            &active,
            journal_record("J-0001", "2027-01-01", "thr_1", "turn_1", "day1"),
        )
        .expect("day1");
    store
        .append_journal(
            &active,
            journal_record("J-0002", "2027-01-02", "thr_2", "turn_2", "day2"),
        )
        .expect("day2");
    let dir = memory_dir(&home, &active);
    let manifest_path = dir.join("index").join("manifest.json");
    let manifest = IndexManifest::parse(&read_text(&manifest_path)).expect("manifest");
    assert_eq!(
        manifest.journal_dates,
        vec!["2027-01-01".to_owned(), "2027-01-02".to_owned()]
    );
    assert!(
        dir.join("index")
            .join("journal")
            .join("2027-01-02.jsonl")
            .is_file()
    );
    assert!(
        dir.join("index")
            .join("journal-keys")
            .join("2027-01-02.jsonl")
            .is_file()
    );
    drop(store);

    fs::write(
        dir.join("journal").join("2027-01-02.jsonl"),
        [0xFF_u8, 0x00, 0xFE],
    )
    .expect("corrupt day2");
    let reopened = open_memory(&home, &active);
    let _ = reopened
        .read_journal(
            &active,
            &JournalQuery {
                date: Some("2027-01-02".to_owned()),
                ..Default::default()
            },
            None,
        )
        .expect("lazy corrupt read");
    assert!(
        reopened
            .diagnostics(&active)
            .expect("diag")
            .iter()
            .any(|diag| diag.kind == "journal_file_corrupt")
    );
    assert!(
        dir.join("journal")
            .join("2027-01-02.jsonl.corrupt")
            .is_file()
    );
    assert!(
        !dir.join("index")
            .join("journal")
            .join("2027-01-02.jsonl")
            .exists()
    );
    assert!(
        !dir.join("index")
            .join("journal-keys")
            .join("2027-01-02.jsonl")
            .exists()
    );
    assert!(
        dir.join("index")
            .join("journal")
            .join("2027-01-01.jsonl")
            .is_file()
    );
    let manifest = IndexManifest::parse(&read_text(&manifest_path)).expect("manifest");
    assert_eq!(manifest.journal_dates, vec!["2027-01-01".to_owned()]);

    // Orphan day indexes are removed by rebuild_index.
    let orphan_day = dir.join("index").join("journal").join("2026-12-31.jsonl");
    let orphan_keys = dir
        .join("index")
        .join("journal-keys")
        .join("2026-12-31.jsonl");
    fs::write(&orphan_day, "orphan\n").expect("orphan day index");
    fs::write(&orphan_keys, "orphan\n").expect("orphan key index");
    reopened.rebuild_index(&active).expect("rebuild");
    assert!(!orphan_day.exists());
    assert!(!orphan_keys.exists());

    // Entry rewrite clears stale parse diagnostics for that path (same-store
    // handle), retaining the backup diagnostic and backup file.
    reopened
        .append_entry(&active, draft(MemoryCategory::Rules, "first"))
        .expect("rule");
    let rules_path = dir.join("rules.md");
    let old = read_text(&rules_path);
    fs::write(
        &rules_path,
        format!("{old}- [R-0099] broken without metadata\n# prose note\n"),
    )
    .expect("damage rules");
    drop(reopened);
    let store_after = open_memory(&home, &active);
    assert!(
        store_after
            .diagnostics(&active)
            .expect("diag")
            .iter()
            .any(|diag| diag.kind == "entry_parse")
    );
    store_after
        .append_entry(&active, draft(MemoryCategory::Rules, "second"))
        .expect("rewrite");
    let diagnostics = store_after.diagnostics(&active).expect("diagnostics");
    assert!(
        diagnostics
            .iter()
            .any(|diag| diag.kind == "entry_backup_created")
    );
    assert!(diagnostics.iter().all(|diag| {
        diag.logical_path.as_deref() != Some("rules.md")
            || !matches!(diag.kind, "entry_parse" | "entry_unexpected_line")
    }));
    assert!(dir.join("rules.md.bak").is_file());
}

#[test]
fn oversized_existing_day_index_is_rewritten_without_size_limit_errors() {
    // N3: derived day/key index compare/write is exempt from the 8 MiB source
    // limit; oversized stale index content is replaced without repeated
    // index_write_failed diagnostics.
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    store
        .append_journal(
            &active,
            journal_record("J-0001", "2027-01-01", "thr_1", "turn_1", "summary"),
        )
        .expect("journal");
    let dir = memory_dir(&home, &active);
    let day_index = dir.join("index").join("journal").join("2027-01-01.jsonl");
    let key_index = dir
        .join("index")
        .join("journal-keys")
        .join("2027-01-01.jsonl");
    let huge = vec![b'x'; 8 * 1024 * 1024 + 64];
    fs::write(&day_index, &huge).expect("huge day index");
    fs::write(&key_index, &huge).expect("huge key index");
    drop(store);

    let reopened = open_memory(&home, &active);
    let hits = reopened
        .search_journal(
            &active,
            &JournalQuery {
                date: Some("2027-01-01".to_owned()),
                ..Default::default()
            },
        )
        .expect("search day");
    assert_eq!(hits.len(), 1);
    let diagnostics = reopened.diagnostics(&active).expect("diagnostics");
    assert!(
        diagnostics
            .iter()
            .all(|diag| diag.kind != "index_write_failed")
    );
    assert!(fs::metadata(&day_index).expect("day meta").len() < 8 * 1024 * 1024);
    assert!(fs::metadata(&key_index).expect("key meta").len() < 8 * 1024 * 1024);
    assert!(read_text(&day_index).contains("\"kind\":\"journal\""));
    assert!(read_text(&key_index).contains("\"kind\":\"journal_key\""));
    // Searching again is stable and does not append duplicate rebuild diags.
    let rebuild_count_before = diagnostics
        .iter()
        .filter(|diag| diag.kind == "index_rebuilt")
        .count();
    let _ = reopened
        .search_journal(
            &active,
            &JournalQuery {
                date: Some("2027-01-01".to_owned()),
                ..Default::default()
            },
        )
        .expect("search again");
    let diagnostics = reopened.diagnostics(&active).expect("diagnostics");
    let rebuild_count_after = diagnostics
        .iter()
        .filter(|diag| diag.kind == "index_rebuilt")
        .count();
    assert_eq!(rebuild_count_before, rebuild_count_after);
}

#[test]
fn truncated_trailing_line_diagnostic_is_not_duplicated_after_append() {
    // N1: a truncated trailing line produces one diagnostic; appending after
    // it does not add a second duplicate diagnostic for the same line.
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    store
        .append_journal(
            &active,
            journal_record("J-0001", "2027-01-01", "thr_1", "turn_1", "healthy"),
        )
        .expect("journal");
    let dir = memory_dir(&home, &active);
    let day_path = dir.join("journal").join("2027-01-01.jsonl");
    {
        let mut file = fs::OpenOptions::new()
            .append(true)
            .open(&day_path)
            .expect("open append");
        file.write_all(b"{\"schema_version\":1,\"id\":\"J-partial\"")
            .expect("partial");
    }
    let reopened = open_memory(&home, &active);
    let _ = reopened
        .search_journal(
            &active,
            &JournalQuery {
                date: Some("2027-01-01".to_owned()),
                ..Default::default()
            },
        )
        .expect("load partial");
    let outcome = reopened
        .append_journal(
            &active,
            journal_record("J-0002", "2027-01-01", "thr_2", "turn_2", "next"),
        )
        .expect("append after partial");
    assert!(matches!(outcome, JournalAppend::Appended { line: 3, .. }));
    let diagnostics = reopened.diagnostics(&active).expect("diagnostics");
    let truncated: Vec<_> = diagnostics
        .iter()
        .filter(|diag| diag.kind == "journal_bad_line" && diag.line == Some(2))
        .collect();
    assert_eq!(truncated.len(), 1, "truncated trailing line diagnosed once");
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
}

#[cfg(unix)]
#[test]
fn update_and_delete_do_not_rewrite_unchanged_state_file() {
    use std::os::unix::fs::MetadataExt;

    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    let r1 = store
        .append_entry(&active, draft(MemoryCategory::Rules, "first"))
        .expect("r1");
    let dir = memory_dir(&home, &active);
    let state_path = dir.join("state.json");
    let state_before = fs::read(&state_path).expect("state bytes");
    let inode_before = fs::metadata(&state_path).expect("meta").ino();

    let mut updated = store.read_entry(&active, "R-0001").expect("entry").entry;
    updated.body = "updated".to_owned();
    store
        .update_entry(&active, MemoryOrigin::User, updated)
        .expect("update");
    assert_eq!(fs::metadata(&state_path).expect("meta").ino(), inode_before);
    assert_eq!(fs::read(&state_path).expect("state bytes"), state_before);
    assert_eq!(
        store
            .read_entry(&active, "R-0001")
            .expect("entry")
            .entry
            .body,
        "updated"
    );

    store
        .delete_entry(&active, MemoryOrigin::User, r1.id)
        .expect("delete");
    assert_eq!(fs::metadata(&state_path).expect("meta").ino(), inode_before);
    assert_eq!(fs::read(&state_path).expect("state bytes"), state_before);
    let next = store
        .append_entry(&active, draft(MemoryCategory::Rules, "next"))
        .expect("next");
    assert_eq!(next.id.to_canonical_string(), "R-0002");
}

#[cfg(unix)]
#[test]
fn journal_io_error_is_not_cached_and_can_retry_after_permission_restored() {
    use std::os::unix::fs::PermissionsExt;

    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    store
        .append_journal(
            &active,
            journal_record("J-0001", "2027-01-01", "thr_1", "turn_1", "summary"),
        )
        .expect("journal");
    let dir = memory_dir(&home, &active);
    let day_path = dir.join("journal").join("2027-01-01.jsonl");
    drop(store);
    let reopened = open_memory(&home, &active);
    // Open tightens permissions; apply the I/O error after open so the lazy
    // journal day load sees the permission failure.
    fs::set_permissions(&day_path, fs::Permissions::from_mode(0o000)).expect("chmod 000");
    // Skip permission-dependent assertion under root/capabilities.
    if fs::read(&day_path).is_ok() {
        fs::set_permissions(&day_path, fs::Permissions::from_mode(0o600)).expect("restore");
        return;
    }
    let first = reopened
        .search_journal(
            &active,
            &JournalQuery {
                date: Some("2027-01-01".to_owned()),
                ..Default::default()
            },
        )
        .expect("io error query");
    assert!(first.is_empty());
    assert!(
        reopened
            .diagnostics(&active)
            .expect("diagnostics")
            .iter()
            .any(|diag| diag.kind == "journal_file_io_error")
    );
    fs::set_permissions(&day_path, fs::Permissions::from_mode(0o600)).expect("restore perms");
    let second = reopened
        .search_journal(
            &active,
            &JournalQuery {
                date: Some("2027-01-01".to_owned()),
                ..Default::default()
            },
        )
        .expect("retry query");
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].id, "J-0001");
}

#[test]
fn journal_key_index_freshness_validation_rebuilds_empty_truncated_stale_and_misdated_indexes() {
    // S1: per-day key index freshness metadata (source bytes/lines/record
    // count/last id) rejects empty, line-truncated, stale/missing, and
    // misdated key files; rebuilds from journal source and writes back; global
    // cross-date idempotency still returns Existing without writing a new day.
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    store
        .append_journal(
            &active,
            journal_record("J-0001", "2027-01-01", "thr_1", "turn_1", "first"),
        )
        .expect("day1");
    let dir = memory_dir(&home, &active);
    let day_path = dir.join("journal").join("2027-01-01.jsonl");
    let day_index = dir.join("index").join("journal").join("2027-01-01.jsonl");
    let key_index = dir
        .join("index")
        .join("journal-keys")
        .join("2027-01-01.jsonl");
    let valid_day_index = read_text(&day_index);
    let valid_key_index = read_text(&key_index);
    assert!(valid_day_index.contains("\"kind\":\"journal_index_meta\""));
    assert!(valid_key_index.contains("\"kind\":\"journal_index_meta\""));
    assert!(valid_key_index.contains("\"record_count\":1"));
    drop(store);
    let reopened = open_memory(&home, &active);

    // Empty key file for a non-empty journal is untrusted -> rebuilt.
    fs::write(&key_index, "").expect("empty key index");
    let outcome = reopened
        .append_journal(
            &active,
            journal_record("J-0002", "2027-01-02", "thr_1", "turn_1", "retry"),
        )
        .expect("retry empty key");
    assert!(matches!(
        outcome,
        JournalAppend::Existing { ref date, line: 1, ref id }
            if date == "2027-01-01" && id == "J-0001"
    ));
    assert!(!dir.join("journal").join("2027-01-02.jsonl").exists());
    assert!(read_text(&key_index).contains("\"kind\":\"journal_key\""));
    assert!(read_text(&key_index).contains("\"record_count\":1"));

    // Truncated at a complete line boundary (header only, count mismatch).
    let header_only = valid_key_index
        .lines()
        .next()
        .expect("header line")
        .to_owned()
        + "\n";
    fs::write(&key_index, &header_only).expect("truncate key index");
    let outcome = reopened
        .append_journal(
            &active,
            journal_record("J-0003", "2027-01-03", "thr_1", "turn_1", "retry"),
        )
        .expect("retry truncated key");
    assert!(matches!(outcome, JournalAppend::Existing { .. }));
    assert!(!dir.join("journal").join("2027-01-03.jsonl").exists());
    assert!(read_text(&key_index).contains("\"kind\":\"journal_key\""));

    // Journal appended but key index missing.
    fs::remove_file(&key_index).expect("remove key index");
    let outcome = reopened
        .append_journal(
            &active,
            journal_record("J-0004", "2027-01-04", "thr_1", "turn_1", "retry"),
        )
        .expect("retry missing key");
    assert!(matches!(outcome, JournalAppend::Existing { .. }));
    assert!(!dir.join("journal").join("2027-01-04.jsonl").exists());
    assert!(read_text(&key_index).contains("\"kind\":\"journal_key\""));

    // Journal appended externally while key index remains old-but-parseable
    // (source byte length mismatch) -> rebuilt/written back and conflict found.
    let extra_line = JournalRecord::turn_summary(
        "J-EXTRA",
        "2027-01-01",
        10,
        "thr_extra",
        "turn_extra",
        "external append",
        "success",
    )
    .to_json_line()
    .expect("json");
    {
        let mut file = fs::OpenOptions::new()
            .append(true)
            .open(&day_path)
            .expect("append journal");
        file.write_all(extra_line.as_bytes()).expect("line");
        file.write_all(b"\n").expect("nl");
    }
    drop(reopened);
    let reopened = open_memory(&home, &active);
    let outcome = reopened
        .append_journal(
            &active,
            journal_record(
                "J-0005",
                "2027-01-05",
                "thr_extra",
                "turn_extra",
                "retry external",
            ),
        )
        .expect("retry stale key");
    assert!(matches!(
        outcome,
        JournalAppend::Existing { ref date, line: 2, ref id }
            if date == "2027-01-01" && id == "J-EXTRA"
    ));
    assert!(!dir.join("journal").join("2027-01-05.jsonl").exists());
    let rebuilt_key = read_text(&key_index);
    assert!(rebuilt_key.contains("J-EXTRA"));
    assert!(rebuilt_key.contains("\"record_count\":2"));
    assert!(rebuilt_key.contains("\"source_lines\":2"));

    // Key record whose date does not match the filename is rejected/rebuilt.
    let key_lines: Vec<&str> = rebuilt_key.lines().collect();
    assert!(key_lines.len() >= 2);
    let bad_key_line = key_lines[1].replace("\"date\":\"2027-01-01\"", "\"date\":\"2027-01-09\"");
    let mut bad_key_text = String::new();
    bad_key_text.push_str(key_lines[0]);
    bad_key_text.push('\n');
    for line in &key_lines[1..] {
        if line == &key_lines[1] {
            bad_key_text.push_str(&bad_key_line);
        } else {
            bad_key_text.push_str(line);
        }
        bad_key_text.push('\n');
    }
    fs::write(&key_index, bad_key_text).expect("misdated key index");
    let outcome = reopened
        .append_journal(
            &active,
            journal_record("J-0006", "2027-01-06", "thr_1", "turn_1", "retry"),
        )
        .expect("retry misdated key");
    assert!(matches!(outcome, JournalAppend::Existing { .. }));
    assert!(!dir.join("journal").join("2027-01-06.jsonl").exists());
    let rebuilt_key = read_text(&key_index);
    assert!(
        !rebuilt_key.contains("\"kind\":\"journal_key\",\"id\":\"J-0001\",\"date\":\"2027-01-09\"")
    );
    assert!(rebuilt_key.contains("\"date\":\"2027-01-01\""));
}

#[test]
fn append_journal_rejects_unverifiable_other_date_key_instead_of_skipping() {
    // S1: an unreadable/corrupt other journal date with untrusted/missing key
    // index cannot be verified; append records a diagnostic and conservatively
    // rejects without writing journal or derived index files.
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    store
        .append_journal(
            &active,
            journal_record("J-0001", "2027-01-01", "thr_1", "turn_1", "day1"),
        )
        .expect("day1");
    store
        .append_journal(
            &active,
            journal_record("J-0002", "2027-01-02", "thr_2", "turn_2", "day2"),
        )
        .expect("day2");
    let dir = memory_dir(&home, &active);
    let journal_dir = dir.join("journal");
    let key2 = dir
        .join("index")
        .join("journal-keys")
        .join("2027-01-02.jsonl");
    let day2_index = dir.join("index").join("journal").join("2027-01-02.jsonl");
    drop(store);

    // Corrupt day2 source and remove its key index so freshness fails and
    // streaming source rebuild fails.
    fs::write(journal_dir.join("2027-01-02.jsonl"), [0xFF_u8, 0x00, 0xFE]).expect("corrupt day2");
    fs::remove_file(&key2).expect("remove day2 key index");
    let reopened = open_memory(&home, &active);
    let error = reopened
        .append_journal(
            &active,
            journal_record("J-0003", "2027-01-03", "thr_3", "turn_3", "blocked"),
        )
        .expect_err("append conservatively rejected");
    assert!(matches!(error, MemoryError::Unavailable(_)));
    assert!(!journal_dir.join("2027-01-03.jsonl").exists());
    assert!(
        !dir.join("index")
            .join("journal")
            .join("2027-01-03.jsonl")
            .exists()
    );
    assert!(
        !dir.join("index")
            .join("journal-keys")
            .join("2027-01-03.jsonl")
            .exists()
    );
    assert!(
        !key2.exists(),
        "no empty key index overwritten for corrupt date"
    );
    assert!(
        !fs::read(day2_index)
            .expect("day2 day index untouched")
            .is_empty()
    );
    assert!(
        reopened
            .diagnostics(&active)
            .expect("diagnostics")
            .iter()
            .any(|diag| diag.kind == "journal_key_unverified"
                && diag.logical_path.as_deref() == Some("index/journal-keys/2027-01-02.jsonl"))
    );
}

#[cfg(unix)]
#[test]
fn append_journal_rejects_transient_journal_load_error_without_mutation() {
    // S2: non-content I/O load failure must not let append continue with an
    // absent day cache, empty index overwrite, ghost LRU entry, or file write.
    use std::os::unix::fs::PermissionsExt;

    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    store
        .append_journal(
            &active,
            journal_record("J-0001", "2027-01-01", "thr_1", "turn_1", "first"),
        )
        .expect("day1");
    let dir = memory_dir(&home, &active);
    let day_path = dir.join("journal").join("2027-01-01.jsonl");
    let day_index = dir.join("index").join("journal").join("2027-01-01.jsonl");
    let key_index = dir
        .join("index")
        .join("journal-keys")
        .join("2027-01-01.jsonl");
    let journal_before = fs::read(&day_path).expect("journal bytes");
    let day_index_before = fs::read(&day_index).expect("day index bytes");
    let key_index_before = fs::read(&key_index).expect("key index bytes");
    drop(store);
    let reopened = open_memory(&home, &active);
    fs::set_permissions(&day_path, fs::Permissions::from_mode(0o000)).expect("chmod 000");
    // Skip permission-dependent assertion under root/capabilities.
    if fs::read(&day_path).is_ok() {
        fs::set_permissions(&day_path, fs::Permissions::from_mode(0o600)).expect("restore");
        return;
    }
    let error = reopened
        .append_journal(
            &active,
            journal_record("J-0002", "2027-01-01", "thr_2", "turn_2", "blocked"),
        )
        .expect_err("append rejected on transient load error");
    assert!(matches!(error, MemoryError::Unavailable(_)));
    assert!(
        reopened
            .diagnostics(&active)
            .expect("diagnostics")
            .iter()
            .any(|diag| diag.kind == "journal_file_io_error")
    );
    fs::set_permissions(&day_path, fs::Permissions::from_mode(0o600)).expect("restore perms");
    assert_eq!(fs::read(&day_path).expect("journal bytes"), journal_before);
    assert_eq!(
        fs::read(&day_index).expect("day index bytes"),
        day_index_before
    );
    assert_eq!(
        fs::read(&key_index).expect("key index bytes"),
        key_index_before
    );
    // Retry after restoring permissions succeeds (no ghost cache/poison).
    let outcome = reopened
        .append_journal(
            &active,
            journal_record("J-0002", "2027-01-01", "thr_2", "turn_2", "retry"),
        )
        .expect("retry append");
    assert!(matches!(outcome, JournalAppend::Appended { line: 2, .. }));
}
