//! Regression tests for review fixes S1-S5, N2, N4, N6.
//!
//! Spec: docs/architecture/memory-store.md, docs/architecture/memory-retrieval.md

mod memory_common;

use std::fs;
use std::io::Write;

use agos_bot::memory::{
    JournalQuery, MemoryCategory, MemoryError, MemoryOrigin, MemoryPath, serialize_entries_file,
};
use memory_common::{
    TempHome, bot, draft, journal_record, memory_dir, open_memory, read_text, sample_entry,
    temp_files,
};

#[test]
fn journal_over_8mib_is_read_best_effort_and_append_rejects_without_quarantine() {
    // S1: journal size limit is enforced before append (no write on TooLarge),
    // oversized existing journal is never quarantined as corrupt and remains
    // searchable line-by-line; appending afterwards fails without mutation.
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    store
        .append_journal(
            &active,
            journal_record("J-0001", "2027-01-01", "thr_1", "turn_1", "healthy"),
        )
        .expect("healthy");
    let dir = memory_dir(&home, &active);
    let journal_dir = dir.join("journal");
    let day_path = journal_dir.join("2027-01-01.jsonl");
    let oversized_line = vec![b'x'; 8 * 1024 * 1024 + 256];
    {
        let mut file = fs::OpenOptions::new()
            .append(true)
            .open(&day_path)
            .expect("open oversized append");
        file.write_all(&oversized_line)
            .expect("write oversized line");
        file.write_all(b"\n").expect("newline");
    }
    let oversized_bytes = fs::read(&day_path).expect("read oversized journal");
    assert!(oversized_bytes.len() > 8 * 1024 * 1024);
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
        .expect("search oversized journal");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].id, "J-0001");
    let diagnostics = reopened.diagnostics(&active).expect("diagnostics");
    assert!(
        diagnostics
            .iter()
            .any(|diag| diag.kind == "journal_file_too_large")
    );
    assert!(
        diagnostics
            .iter()
            .any(|diag| diag.kind == "journal_bad_line" && diag.line == Some(2))
    );
    assert!(
        !journal_dir.join("2027-01-01.jsonl.corrupt").exists(),
        "oversized journal must not be quarantined as corrupt"
    );
    assert_eq!(
        fs::read(&day_path).expect("journal bytes unchanged"),
        oversized_bytes
    );

    let error = reopened
        .append_journal(
            &active,
            journal_record("J-0002", "2027-01-01", "thr_2", "turn_2", "blocked"),
        )
        .expect_err("append beyond 8 MiB must fail");
    assert!(matches!(error, MemoryError::TooLarge(_)));
    assert_eq!(
        fs::read(&day_path).expect("journal bytes unchanged after rejected append"),
        oversized_bytes
    );
    assert_eq!(
        reopened
            .search_journal(
                &active,
                &JournalQuery {
                    date: Some("2027-01-01".to_owned()),
                    ..Default::default()
                },
            )
            .expect("still searchable")
            .len(),
        1
    );
}

#[test]
fn inv_mem_8_staged_automatic_protection_and_cross_file_provenance() {
    // INV-MEM-8: automatic staged flows cannot create protected entries;
    // protected entries may only migrate verbatim across files for P3 splits;
    // non-protected cross-file moves must preserve provenance/confirmation.
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    let user_entry = store
        .append_entry(
            &active,
            draft(MemoryCategory::Rules, "user protected").with_origin(MemoryOrigin::User),
        )
        .expect("user entry");
    let pinned_fact = store
        .append_entry(
            &active,
            draft(MemoryCategory::Facts, "pinned fact").pinned(),
        )
        .expect("pinned");
    let auto_rule = store
        .append_entry(&active, draft(MemoryCategory::Rules, "auto rule"))
        .expect("auto rule");
    let auto_fact = store
        .append_entry(&active, draft(MemoryCategory::Facts, "auto fact"))
        .expect("auto fact");

    // 1) Automatic staged creation of new protected entries (origin=user or
    // pinned/user) is rejected in every file.
    for actor in [MemoryOrigin::Extract, MemoryOrigin::Tidy] {
        for (mut protected_new, shard_name) in [
            (
                sample_entry("R-0100", MemoryCategory::Rules, "forged user"),
                "rules/forged-user.md",
            ),
            (
                sample_entry("R-0101", MemoryCategory::Rules, "forged pinned"),
                "rules/forged-pinned.md",
            ),
        ] {
            if shard_name.contains("user") {
                protected_new.origin = MemoryOrigin::User;
                protected_new.user = true;
            } else {
                protected_new.pinned = true;
            }
            let path = MemoryPath::parse(shard_name).expect("shard");
            let text = serialize_entries_file(&path, std::slice::from_ref(&protected_new))
                .expect("serialize");
            let error = store
                .apply_staged_text(&active, actor, vec![(path, text.into_bytes())])
                .expect_err("automatic staged protected creation rejected");
            assert!(matches!(error, MemoryError::ProtectedEntry(_)));
            assert!(
                !memory_dir(&home, &active)
                    .join("rules")
                    .join(shard_name.rsplit('/').next().unwrap_or(shard_name))
                    .exists()
            );
        }
    }

    // 2) Protected entry split/migrated verbatim to another file is allowed.
    let rules_path = MemoryPath::parse("rules.md").expect("rules");
    let global_path = MemoryPath::parse("rules/global.md").expect("global");
    let rules_text =
        serialize_entries_file(&rules_path, std::slice::from_ref(&auto_rule)).expect("serialize");
    let global_text = serialize_entries_file(
        &global_path,
        &[store.read_entry(&active, "R-0001").expect("user").entry],
    )
    .expect("serialize");
    store
        .apply_staged_text(
            &active,
            MemoryOrigin::Tidy,
            vec![
                (rules_path.clone(), rules_text.into_bytes()),
                (global_path.clone(), global_text.into_bytes()),
            ],
        )
        .expect("verbatim protected migration");
    let moved_user = store.read_entry(&active, "R-0001").expect("moved user");
    assert_eq!(moved_user.logical_path, "rules/global.md");
    assert_eq!(moved_user.entry, user_entry);
    assert_eq!(
        store
            .read_entry(&active, "R-0002")
            .expect("auto rule")
            .logical_path,
        "rules.md"
    );

    // 3) Modified/removed protected entries in staged rewrites are rejected.
    let mut changed_user = user_entry.clone();
    changed_user.body = "tampered".to_owned();
    let changed_global = serialize_entries_file(&global_path, std::slice::from_ref(&changed_user))
        .expect("serialize");
    assert!(matches!(
        store.apply_staged_text(
            &active,
            MemoryOrigin::Tidy,
            vec![(global_path.clone(), changed_global.into_bytes())],
        ),
        Err(MemoryError::ProtectedEntry(_))
    ));
    let mut dropped_confirm = user_entry.clone();
    dropped_confirm.confirmed = vec!["user:other".to_owned()];
    let dropped_global =
        serialize_entries_file(&global_path, std::slice::from_ref(&dropped_confirm))
            .expect("serialize");
    assert!(matches!(
        store.apply_staged_text(
            &active,
            MemoryOrigin::Tidy,
            vec![(global_path.clone(), dropped_global.into_bytes())],
        ),
        Err(MemoryError::ProtectedEntry(_))
    ));
    assert!(matches!(
        store.apply_staged_text(
            &active,
            MemoryOrigin::Tidy,
            vec![(global_path.clone(), Vec::new())],
        ),
        Err(MemoryError::ProtectedEntry(_))
    ));

    // 4) Non-protected cross-file move dropping provenance is rejected;
    // preserving provenance succeeds.
    let facts_path = MemoryPath::parse("facts.md").expect("facts");
    let sub_path = MemoryPath::parse("facts/sub.md").expect("sub");
    let mut moved_fact = auto_fact.clone();
    moved_fact.src = vec!["thread:other/turn:other".to_owned()];
    let facts_without_f2 = serialize_entries_file(&facts_path, std::slice::from_ref(&pinned_fact))
        .expect("serialize facts");
    let sub_bad =
        serialize_entries_file(&sub_path, std::slice::from_ref(&moved_fact)).expect("serialize");
    assert!(matches!(
        store.apply_staged_text(
            &active,
            MemoryOrigin::Tidy,
            vec![
                (facts_path.clone(), facts_without_f2.clone().into_bytes()),
                (sub_path.clone(), sub_bad.into_bytes()),
            ],
        ),
        Err(MemoryError::ProvenanceLoss(_))
    ));
    assert_eq!(
        store
            .read_entry(&active, "F-0002")
            .expect("fact")
            .logical_path,
        "facts.md"
    );
    let sub_good = serialize_entries_file(&sub_path, std::slice::from_ref(&auto_fact))
        .expect("serialize sub good");
    store
        .apply_staged_text(
            &active,
            MemoryOrigin::Tidy,
            vec![
                (facts_path.clone(), facts_without_f2.into_bytes()),
                (sub_path.clone(), sub_good.into_bytes()),
            ],
        )
        .expect("preserved provenance move");
    assert_eq!(
        store
            .read_entry(&active, "F-0002")
            .expect("moved fact")
            .logical_path,
        "facts/sub.md"
    );
    assert_eq!(
        store
            .read_entry(&active, "F-0001")
            .expect("pinned")
            .logical_path,
        "facts.md"
    );

    // 5) Automatic staged rewrite cannot add pinned/user markers to existing
    // non-protected entries either.
    let mut auto_to_pinned = auto_rule.clone();
    auto_to_pinned.pinned = true;
    let forged = serialize_entries_file(&rules_path, &[auto_to_pinned]).expect("serialize");
    assert!(matches!(
        store.apply_staged_text(
            &active,
            MemoryOrigin::Extract,
            vec![(rules_path, forged.into_bytes())],
        ),
        Err(MemoryError::ProtectedEntry(_))
    ));
}

#[test]
fn entry_file_prose_and_bad_lines_are_diagnosed_backed_up_and_staged_prose_preserved() {
    // S3: unexpected non-entry lines/knowledge prose are diagnosed; rewriting
    // a lossy file backs up old content instead of silently dropping it;
    // staged exact writes allow P3 index/instruction prose verbatim.
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    store
        .append_entry(&active, draft(MemoryCategory::Rules, "first rule"))
        .expect("first");
    let dir = memory_dir(&home, &active);
    let rules_path = dir.join("rules.md");
    let old_text = read_text(&rules_path);
    let with_lossy = format!(
        "{old_text}- [R-0099] broken entry without metadata\n# Rules index notes\nRead rules in order.\n"
    );
    fs::write(&rules_path, &with_lossy).expect("write lossy rules");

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
    assert!(
        diagnostics
            .iter()
            .any(|diag| diag.kind == "entry_unexpected_line" && diag.line == Some(4))
    );

    let second = reopened
        .append_entry(&active, draft(MemoryCategory::Rules, "second rule"))
        .expect("append over lossy file");
    assert_eq!(second.id.to_canonical_string(), "R-0002");
    let backup_path = dir.join("rules.md.bak");
    assert!(backup_path.is_file(), "lossy old file must be backed up");
    let backup = read_text(&backup_path);
    assert!(backup.contains("- [R-0099] broken entry without metadata"));
    assert!(backup.contains("# Rules index notes"));
    assert!(backup.contains("Read rules in order."));
    let active_text = read_text(&rules_path);
    assert!(!active_text.contains("R-0099"));
    assert!(!active_text.contains("Rules index notes"));
    assert!(active_text.contains("first rule"));
    assert!(active_text.contains("second rule"));
    let clean = open_memory(&home, &active);
    let clean_diagnostics = clean.diagnostics(&active).expect("diagnostics");
    assert!(
        clean_diagnostics
            .iter()
            .all(|diag| diag.kind != "entry_parse" && diag.kind != "entry_unexpected_line")
    );

    // Knowledge shard with P3-style prose can be written verbatim via staged
    // apply (non-entry prose allowed; malformed entry blocks still rejected).
    let knowledge = clean
        .append_entry(
            &active,
            draft(MemoryCategory::Knowledge, "Summary: use guide").with_title("Guide"),
        )
        .expect("knowledge");
    let k_flat = MemoryPath::parse("knowledge.md").expect("flat");
    let k_shard = MemoryPath::parse("knowledge/guide.md").expect("shard");
    let guide_entries = serialize_entries_file(
        &k_shard,
        &[clean.read_entry(&active, "K-0001").expect("k entry").entry],
    )
    .expect("serialize");
    let prose_file = format!("# Guide\nRead this shard first.\n\n{guide_entries}");
    clean
        .apply_staged_text(
            &active,
            MemoryOrigin::Tidy,
            vec![
                (k_flat, Vec::new()),
                (k_shard.clone(), prose_file.clone().into_bytes()),
            ],
        )
        .expect("staged prose preserved");
    let guide_path = dir.join("knowledge").join("guide.md");
    assert_eq!(read_text(&guide_path), prose_file);
    let reopened = open_memory(&home, &active);
    let diagnostics = reopened.diagnostics(&active).expect("diagnostics");
    assert!(diagnostics.iter().any(|diag| {
        diag.kind == "entry_unexpected_line"
            && diag.logical_path.as_deref() == Some("knowledge/guide.md")
    }));
    assert_eq!(
        reopened
            .read_entry(&active, &knowledge.id.to_canonical_string())
            .expect("guide entry")
            .logical_path,
        "knowledge/guide.md"
    );

    // Appending into a prose-bearing shard backs up old prose instead of
    // silently dropping it, then writes canonical entries.
    let new_k = reopened
        .append_entry(
            &active,
            draft(MemoryCategory::Knowledge, "Summary: second")
                .with_title("Second")
                .with_path(k_shard.clone()),
        )
        .expect("append shard");
    assert_eq!(new_k.id.to_canonical_string(), "K-0002");
    let guide_backup = dir.join("knowledge").join("guide.md.bak");
    assert!(guide_backup.is_file());
    assert!(read_text(&guide_backup).contains("# Guide"));
    assert!(read_text(&guide_path).contains("K-0002"));
    assert!(!read_text(&guide_path).contains("# Guide"));

    // Malformed staged entry blocks are still rejected.
    let malformed = b"## [K-0003] bad\nno metadata comment\n".to_vec();
    assert!(matches!(
        reopened.apply_staged_text(&active, MemoryOrigin::User, vec![(k_shard, malformed)],),
        Err(MemoryError::StagedWrite(_))
    ));
}

#[test]
fn entry_and_state_stage_atomically_and_state_failure_never_reuses_ids() {
    // S4: entry files and state.json are one staged atomic batch; state write
    // failure fails the whole mutation without partial files, ID reuse, or
    // deleting entries; delete/update persist state.
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    let r1 = store
        .append_entry(&active, draft(MemoryCategory::Rules, "first rule"))
        .expect("r1");
    assert_eq!(r1.id.to_canonical_string(), "R-0001");
    let dir = memory_dir(&home, &active);
    let state_path = dir.join("state.json");
    let rules_path = dir.join("rules.md");
    let original_state = fs::read(&state_path).expect("state bytes");
    let original_rules = fs::read(&rules_path).expect("rules bytes");

    // Deterministic failure injection: replace state.json with a directory so
    // the batch staging fails when resolving the state destination.
    fs::remove_file(&state_path).expect("remove state");
    fs::create_dir(&state_path).expect("state as directory");
    let error = store
        .append_entry(&active, draft(MemoryCategory::Rules, "must rollback"))
        .expect_err("append fails when state cannot be staged");
    assert!(matches!(
        error,
        MemoryError::InvalidPath(_) | MemoryError::StagedWrite(_) | MemoryError::Io { .. }
    ));
    assert!(store.read_entry(&active, "R-0002").is_err());
    assert_eq!(
        store
            .read_entry(&active, "R-0001")
            .expect("old entry")
            .entry
            .body,
        "first rule"
    );
    assert_eq!(
        fs::read(&rules_path).expect("rules unchanged"),
        original_rules
    );
    assert!(temp_files(&dir).is_empty());
    assert!(
        store
            .delete_entry(&active, MemoryOrigin::User, r1.id)
            .is_err()
    );
    assert_eq!(
        store
            .read_entry(&active, "R-0001")
            .expect("old entry retained")
            .entry
            .body,
        "first rule"
    );

    // Staged entry rewrite also fails atomically when state cannot be staged.
    let changed_rules = String::from_utf8(original_rules.clone())
        .expect("utf8")
        .replace("first rule", "staged change");
    let error = store
        .apply_staged_text(
            &active,
            MemoryOrigin::User,
            vec![(
                MemoryPath::parse("rules.md").expect("path"),
                changed_rules.into_bytes(),
            )],
        )
        .expect_err("staged rewrite fails when state fails");
    assert!(matches!(
        error,
        MemoryError::InvalidPath(_) | MemoryError::StagedWrite(_) | MemoryError::Io { .. }
    ));
    assert_eq!(
        fs::read(&rules_path).expect("rules unchanged"),
        original_rules
    );
    assert!(temp_files(&dir).is_empty());

    // Restore state and verify delete persists state so deleted IDs are not
    // reused after reopen.
    fs::remove_dir(&state_path).expect("remove state dir");
    fs::write(&state_path, &original_state).expect("restore state");
    let removed = store
        .delete_entry(&active, MemoryOrigin::User, r1.id)
        .expect("delete persists state");
    assert_eq!(removed.id, r1.id);
    assert!(state_path.is_file());
    let state_after_delete = store.state_snapshot(&active).expect("state");
    assert_eq!(state_after_delete.next_ids.rules, 2);
    drop(store);
    let reopened = open_memory(&home, &active);
    let next = reopened
        .append_entry(&active, draft(MemoryCategory::Rules, "after delete"))
        .expect("append after reopen");
    assert_eq!(
        next.id.to_canonical_string(),
        "R-0002",
        "deleted R-0001 must not be reused"
    );
    let reopened = open_memory(&home, &active);
    assert_eq!(
        reopened
            .state_snapshot(&active)
            .expect("state")
            .next_ids
            .rules,
        3
    );
}

#[test]
fn journal_lazy_loading_reads_only_queried_dates_and_rebuilds_per_day_index() {
    // S5: open only discovers journal dates; search/read/idempotency load only
    // queried day shards lazily with a bounded cache, and rebuild per-day index.
    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    for day in 1..=6 {
        let date = format!("2027-01-0{day}");
        let record = journal_record(
            &format!("J-day-{day}"),
            &date,
            &format!("thr_day_{day}"),
            &format!("turn_day_{day}"),
            "daily summary",
        );
        store.append_journal(&active, record).expect("append day");
    }
    let dir = memory_dir(&home, &active);
    fs::remove_dir_all(dir.join("index")).expect("remove derived index");
    drop(store);

    let reopened = open_memory(&home, &active);
    // Open rebuilt only entry index/manifest; no journal day index or content
    // is read while opening.
    assert!(dir.join("index").join("entries.jsonl").is_file());
    assert!(dir.join("index").join("manifest.json").is_file());
    assert!(
        !dir.join("index")
            .join("journal")
            .join("2027-01-03.jsonl")
            .exists()
    );
    assert!(
        reopened
            .diagnostics(&active)
            .expect("diagnostics")
            .iter()
            .all(|diag| diag.kind != "journal_file_corrupt")
    );

    // Querying only 2027-01-03 builds only that day's derived index.
    let hits = reopened
        .search_journal(
            &active,
            &JournalQuery {
                date: Some("2027-01-03".to_owned()),
                ..Default::default()
            },
        )
        .expect("date search");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].id, "J-day-3");
    assert!(
        dir.join("index")
            .join("journal")
            .join("2027-01-03.jsonl")
            .is_file()
    );
    // Later dates are not loaded/verified until queried; earlier dates may have
    // their key indexes freshness-checked/rebuilt for cross-date duplicate
    // detection while loading the queried day.
    assert!(
        !dir.join("index")
            .join("journal")
            .join("2027-01-04.jsonl")
            .exists()
    );

    // Date range query loads only selected dates and returns correct rows.
    let hits = reopened
        .search_journal(
            &active,
            &JournalQuery {
                date_from: Some("2027-01-05".to_owned()),
                date_to: Some("2027-01-06".to_owned()),
                ..Default::default()
            },
        )
        .expect("range search");
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[0].date, "2027-01-05");
    assert_eq!(hits[1].date, "2027-01-06");
    assert!(
        dir.join("index")
            .join("journal")
            .join("2027-01-06.jsonl")
            .is_file()
    );
    // Direct read of one line lazily loads that day too.
    let records = reopened
        .read_journal(
            &active,
            &JournalQuery {
                date: Some("2027-01-02".to_owned()),
                ..Default::default()
            },
            Some(1),
        )
        .expect("line read");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].record.id, "J-day-2");

    // Corrupt unqueried journal day is not diagnosed on open; accessing that
    // date diagnoses/quarantines lazily while other dates remain searchable.
    drop(reopened);
    let journal_dir = dir.join("journal");
    fs::write(journal_dir.join("2027-01-09.jsonl"), [0xFF_u8, 0x00]).expect("write corrupt day");
    let reopened = open_memory(&home, &active);
    assert!(
        reopened
            .diagnostics(&active)
            .expect("diagnostics")
            .iter()
            .all(|diag| diag.kind != "journal_file_corrupt")
    );
    let _ = reopened
        .search_journal(
            &active,
            &JournalQuery {
                date: Some("2027-01-01".to_owned()),
                ..Default::default()
            },
        )
        .expect("healthy date search");
    assert!(
        reopened
            .diagnostics(&active)
            .expect("diagnostics")
            .iter()
            .all(|diag| diag.kind != "journal_file_corrupt")
    );
    let _ = reopened
        .read_journal(
            &active,
            &JournalQuery {
                date: Some("2027-01-09".to_owned()),
                ..Default::default()
            },
            None,
        )
        .expect("corrupt date read");
    assert!(
        reopened
            .diagnostics(&active)
            .expect("diagnostics")
            .iter()
            .any(|diag| diag.kind == "journal_file_corrupt"
                && diag.logical_path.as_deref() == Some("journal/2027-01-09.jsonl"))
    );
    assert!(journal_dir.join("2027-01-09.jsonl.corrupt").is_file());
}

#[cfg(unix)]
#[test]
fn open_does_not_rewrite_unchanged_state_index_and_tightens_permissions() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let home = TempHome::new();
    let active = bot(1);
    let store = open_memory(&home, &active);
    store
        .append_entry(&active, draft(MemoryCategory::Rules, "rule"))
        .expect("rule");
    store
        .append_journal(
            &active,
            journal_record("J-0001", "2027-01-01", "thr_1", "turn_1", "summary"),
        )
        .expect("journal");
    let dir = memory_dir(&home, &active);
    let watched = [
        dir.join("state.json"),
        dir.join("rules.md"),
        dir.join("index").join("entries.jsonl"),
        dir.join("index").join("manifest.json"),
    ];
    let before_inodes: Vec<u64> = watched
        .iter()
        .map(|path| fs::metadata(path).expect("metadata").ino())
        .collect();
    drop(store);
    let reopened = open_memory(&home, &active);
    let diagnostics = reopened.diagnostics(&active).expect("diagnostics");
    assert!(
        diagnostics
            .iter()
            .all(|diag| diag.kind != "state_write_failed" && diag.kind != "index_write_failed")
    );
    let after_inodes: Vec<u64> = watched
        .iter()
        .map(|path| fs::metadata(path).expect("metadata").ino())
        .collect();
    assert_eq!(
        before_inodes, after_inodes,
        "unchanged state/index files must not be rewritten on open"
    );

    // Pre-existing loose permissions are tightened to 0700/0600 on open.
    drop(reopened);
    fn loosen(root: &std::path::Path) {
        for entry in fs::read_dir(root).expect("read dir").flatten() {
            let path = entry.path();
            if path.is_dir() {
                fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("chmod dir");
                loosen(&path);
            } else {
                fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).expect("chmod file");
            }
        }
    }
    loosen(&dir);
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).expect("chmod root");
    let reopened = open_memory(&home, &active);
    assert_eq!(
        fs::metadata(&dir).expect("meta").permissions().mode() & 0o777,
        0o700
    );
    for subdir in ["journal", "index", "index/journal"] {
        let path = dir.join(subdir);
        if path.is_dir() {
            assert_eq!(
                fs::metadata(&path).expect("meta").permissions().mode() & 0o777,
                0o700,
                "{subdir} must be tightened to 0700"
            );
        }
    }
    for file in [
        "rules.md",
        "state.json",
        "journal/2027-01-01.jsonl",
        "index/entries.jsonl",
        "index/manifest.json",
    ] {
        let path = dir.join(file);
        if path.is_file() {
            assert_eq!(
                fs::metadata(&path).expect("meta").permissions().mode() & 0o777,
                0o600,
                "{file} must be tightened to 0600"
            );
        }
    }
    let _ = reopened;
}
