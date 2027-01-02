//! Revision, change history, redo-tx, and `MemoryChangeBlock` tests.
//!
//! Spec: docs/architecture/memory-store.md
//! Invariants: INV-MEM-2, INV-MEM-4, INV-MEM-9, INV-MEM-21, INV-MEM-22, INV-MEM-24.

use super::test_support::*;
use crate::memory::batch::{Batch, BatchActor, EntryDraft, MemoryOp, StatePatch};
use crate::memory::changes::{
    self, CHANGE_SCHEMA_VERSION, CHANGES_FILE, ChangeActor, ChangeOp, LayoutOp,
    build_memory_change_block,
};
use crate::memory::config::MemoryConfig;
use crate::memory::fs as memio;
use crate::memory::model::{EntryOrigin, PagePath};
use crate::memory::state::{MEMORY_SCHEMA_VERSION, State, TidyState};
use crate::memory::store::{BotStore, FaultPoint, StoreError, memory_root_for};
use agos_domain::{
    ContentBlock, DeterministicIdGenerator, IdGenerator, ItemType, LogicalHistory,
    MemoryChangeTier, Message, MessageSource, Provenance, SpecialPayload, ThreadId, Timestamp,
};
use std::collections::BTreeMap;
use std::sync::Arc;

fn root(fixture: &Fixture, bot_id: &agos_domain::BotId) -> std::path::PathBuf {
    memory_root_for(fixture.home.path(), bot_id)
}

fn read_records(root: &std::path::Path) -> Vec<changes::ChangeRecord> {
    let bytes = memio::abs_read(&root.join(CHANGES_FILE)).expect("changes bytes");
    let text = String::from_utf8(bytes).expect("utf8 changes");
    text.lines()
        .filter(|line| !line.is_empty())
        .map(|line| changes::ChangeRecord::from_line_str(line).expect("valid change line"))
        .collect()
}

fn commit_add(
    store: &mut BotStore,
    msg: &str,
    page: &str,
    summary: &str,
) -> crate::memory::store::CommitReport {
    store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse(page).unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![msg.to_owned()],
                    format!("{summary}\nfull body secret tail"),
                ),
            }]),
        )
        .expect("commit add")
}

#[test]
fn revision_matrix_and_schema2_changes_inv_mem_21() {
    // INV-MEM-21: only commits that change content/layout advance revision by
    // exactly one and append one logical change record in the same atomic batch.
    let fixture = Fixture::new("rev-matrix");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    let root_dir = root(&fixture, &bot_id);
    assert_eq!(store.state().schema_version, MEMORY_SCHEMA_VERSION);
    assert_eq!(MEMORY_SCHEMA_VERSION, 2);
    assert_eq!(store.state().revision, 0);
    let state_text =
        String::from_utf8(memio::abs_read(&root_dir.join("state.json")).unwrap()).unwrap();
    assert!(state_text.contains("\"schema_version\":2"), "{state_text}");
    assert!(state_text.contains("\"revision\":0"), "{state_text}");
    assert!(read_records(&root_dir).is_empty());

    let report = commit_add(&mut store, &msg, "facts.md", "Fact one");
    assert!(report.change_appended);
    assert_eq!(report.revision, 1);
    assert_eq!(store.state().revision, 1);
    let records = read_records(&root_dir);
    assert_eq!(records.len(), 1);
    let first = &records[0];
    assert_eq!(first.schema_version, CHANGE_SCHEMA_VERSION);
    assert_eq!(first.revision, 1);
    assert_eq!(first.from_revision, 0);
    assert_eq!(first.actor, ChangeActor::Collector);
    assert_eq!(first.changes.len(), 1);
    assert_eq!(first.changes[0].op, ChangeOp::Added);
    assert_eq!(first.changes[0].ref_id, "F-0001");
    assert_eq!(first.changes[0].page, "facts.md");
    assert_eq!(first.changes[0].summary, "Fact one");
    assert_eq!(first.content_digest.len(), 16);
    let first_line = {
        let bytes = memio::abs_read(&root_dir.join(CHANGES_FILE)).unwrap();
        String::from_utf8(bytes)
            .unwrap()
            .lines()
            .next()
            .unwrap()
            .to_owned()
    };
    assert!(!first_line.contains("full body secret tail"));
    assert!(!first_line.contains(&fixture.home.path().to_string_lossy().into_owned()));

    // State-only pending/tidy watermark commits never advance revision.
    let report = store
        .commit(Batch::new(BatchActor::Tidy).with_state(StatePatch {
            pending: Some(Vec::new()),
            tidy: Some(TidyState {
                watermark: Some("2027-01-01".to_owned()),
                run: None,
            }),
        }))
        .expect("state-only");
    assert!(!report.change_appended);
    assert_eq!(store.state().revision, 1);
    assert_eq!(read_records(&root_dir).len(), 1);

    // Journal-only collector commit (writes: []) does not advance revision.
    let journal = sample_journal(&fixture.ids, "2027-01-01");
    let report = store
        .commit(Batch::new(BatchActor::Collector).with_journal(journal))
        .expect("journal-only");
    assert!(report.journal_appended);
    assert!(!report.change_appended);
    assert_eq!(store.state().revision, 1);
    assert_eq!(read_records(&root_dir).len(), 1);

    // Multiple ops in one batch advance revision exactly once with sorted records.
    let report = store
        .commit(Batch::new(BatchActor::Collector).with_ops(vec![
            MemoryOp::AddEntry {
                target: PagePath::parse("knowledge.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-02",
                    EntryOrigin::Collect,
                    vec![msg.clone()],
                    "Knowledge one\nbody",
                ),
            },
            MemoryOp::AddEntry {
                target: PagePath::parse("rules.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-02",
                    EntryOrigin::Collect,
                    vec![msg.clone()],
                    "Rule one\nbody",
                ),
            },
        ]))
        .expect("multi op");
    assert_eq!(report.revision, 2);
    let records = read_records(&root_dir);
    assert_eq!(records.len(), 2);
    let second = &records[1];
    assert_eq!(second.revision, 2);
    assert_eq!(second.from_revision, 1);
    assert_eq!(second.changes.len(), 2);
    assert_eq!(second.changes[0].ref_id, "K-0001");
    assert_eq!(second.changes[1].ref_id, "R-0001");

    // Update -> superseded old + updated new; archive -> removed + archive layout.
    let report = store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::UpdateEntry {
                id: crate::memory::model::EntryId::parse("F-0001").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-03",
                    EntryOrigin::Collect,
                    vec![msg.clone()],
                    "Fact two\nbody",
                ),
            }]),
        )
        .expect("update");
    assert_eq!(report.revision, 3);
    let third = read_records(&root_dir).pop().unwrap();
    assert!(
        third
            .changes
            .iter()
            .any(|entry| { entry.op == ChangeOp::Superseded && entry.ref_id == "F-0001" })
    );
    assert!(
        third
            .changes
            .iter()
            .any(|entry| { entry.op == ChangeOp::Updated && entry.ref_id == "F-0002" })
    );

    let report = store
        .commit(
            Batch::new(BatchActor::Tidy).with_ops(vec![MemoryOp::ArchiveEntry {
                id: crate::memory::model::EntryId::parse("K-0001").unwrap(),
            }]),
        )
        .expect("archive");
    assert_eq!(report.revision, 4);
    let fourth = read_records(&root_dir).pop().unwrap();
    assert_eq!(fourth.actor, ChangeActor::Tidy);
    assert!(
        fourth
            .changes
            .iter()
            .any(|entry| { entry.op == ChangeOp::Removed && entry.ref_id == "K-0001" })
    );
    assert!(fourth.layout.iter().any(|item| {
        item.op == LayoutOp::Archive && item.page == "archive/knowledge/2027-01-02.md"
    }));

    // Move -> updated logical page + move layout; header -> header layout.
    let report = store
        .commit(Batch::new(BatchActor::Tidy).with_ops(vec![
            MemoryOp::MoveEntry {
                id: crate::memory::model::EntryId::parse("F-0002").unwrap(),
                target: PagePath::parse("facts/moved.md").unwrap(),
            },
            MemoryOp::SetPageHeader {
                page: PagePath::parse("rules.md").unwrap(),
                header: "# Rules\nCustom header".to_owned(),
            },
        ]))
        .expect("move/header");
    assert_eq!(report.revision, 5);
    let fifth = read_records(&root_dir).pop().unwrap();
    assert!(fifth.layout.iter().any(|item| {
        item.op == LayoutOp::Move
            && item.from.as_deref() == Some("facts.md")
            && item.target.as_deref() == Some("facts/moved.md")
    }));
    assert!(fifth.layout.iter().any(|item| {
        item.op == LayoutOp::Header && item.page == "rules.md" && item.header_digest.is_some()
    }));

    // Old records are immutable append-only history (prefix bytes unchanged).
    let bytes = memio::abs_read(&root_dir.join(CHANGES_FILE)).unwrap();
    let text = String::from_utf8(bytes).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 5);
    assert_eq!(lines[0], first_line);

    // Legacy schema 1 state is explicitly rejected with a new-store hint.
    drop(store);
    let state_path = root_dir.join("state.json");
    let legacy = String::from_utf8(memio::abs_read(&state_path).unwrap())
        .unwrap()
        .replace("\"schema_version\":2", "\"schema_version\":1");
    memio::abs_write(&state_path, legacy.as_bytes());
    let err = BotStore::open(fixture.home.path(), &bot_id, resolver).unwrap_err();
    assert!(matches!(
        err,
        StoreError::SchemaVersionMismatch {
            expected: 2,
            found: 1
        }
    ));
    assert!(err.to_string().contains("create a new memory store"));
    assert!(!root_dir.join("state.corrupt").exists());
}

#[test]
fn mechanical_shard_advances_revision_once_with_layout_shard_inv_mem_21() {
    // INV-MEM-21: mechanical shard safety valve commits through the same path
    // and advances revision exactly once with shard/header layout records.
    let fixture = Fixture::new("rev-shard");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let config = MemoryConfig {
        shard_hard_bytes: 120,
        ..MemoryConfig::default()
    };
    let root_dir = root(&fixture, &bot_id);
    let mut store = BotStore::open_with_config(fixture.home.path(), &bot_id, resolver, config)
        .expect("open shard store");
    let report = store
        .commit(Batch::new(BatchActor::Collector).with_ops(vec![
            MemoryOp::AddEntry {
                target: PagePath::parse("rules.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![msg.clone()],
                    "Rule alpha\nbody alpha",
                ),
            },
            MemoryOp::AddEntry {
                target: PagePath::parse("rules.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![msg.clone()],
                    "Rule beta\nbody beta",
                ),
            },
        ]))
        .expect("shard commit");
    assert_eq!(report.revision, 1);
    assert!(report.change_appended);
    let records = read_records(&root_dir);
    assert_eq!(records.len(), 1);
    let record = &records[0];
    assert_eq!(record.revision, 1);
    assert!(record.layout.iter().any(|item| item.op == LayoutOp::Shard));
    assert!(record.layout.iter().any(|item| item.op == LayoutOp::Move));
    assert!(record.layout.iter().any(|item| item.op == LayoutOp::Header));
    // Entries remain intact on shard pages.
    let rules = PagePath::parse("rules.md").unwrap();
    assert!(store.view().page(&rules).unwrap().entries.is_empty());
    assert!(
        store
            .view()
            .entry(crate::memory::model::EntryId::parse("R-0001").unwrap())
            .is_some()
    );
    assert!(
        store
            .view()
            .entry(crate::memory::model::EntryId::parse("R-0002").unwrap())
            .is_some()
    );
}

#[test]
fn change_tx_half_line_and_torn_tail_recovery_inv_mem_21_4() {
    // INV-MEM-4 / INV-MEM-21: change append participates in redo-tx; half-line
    // crashes roll forward without duplicating rows; orphan torn tails truncate.
    let fixture = Fixture::new("rev-tx-half");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(AcceptAllResolver);
    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    let root_dir = root(&fixture, &bot_id);
    let journal = sample_journal(&fixture.ids, "2027-01-01");
    let batch = Batch::new(BatchActor::Collector)
        .with_ops(vec![MemoryOp::AddEntry {
            target: PagePath::parse("facts.md").unwrap(),
            draft: EntryDraft::new(
                "2027-01-01",
                EntryOrigin::Collect,
                vec![msg.clone()],
                "Recovered fact\nbody",
            ),
        }])
        .with_journal(journal);
    store.arm_fault(FaultPoint::DuringChangeHalfLine);
    let err = store.commit(batch).unwrap_err();
    assert!(matches!(
        err,
        StoreError::InjectedCrash(FaultPoint::DuringChangeHalfLine)
    ));
    let changes_bytes = memio::abs_read(&root_dir.join(CHANGES_FILE)).unwrap();
    assert!(!changes_bytes.ends_with(b"\n"));
    drop(store);

    let store = open_store(&fixture, &bot_id, resolver.clone());
    assert!(
        store
            .diagnostics()
            .iter()
            .any(|line| line.contains("tx_recovered"))
    );
    assert_eq!(store.state().revision, 1);
    assert!(store.view().history_continuous());
    assert!(store.view().history_digest_matches());
    let records = read_records(&root_dir);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].revision, 1);
    assert_eq!(records[0].changes[0].ref_id, "F-0001");
    drop(store);

    let snapshot = {
        let mut map = BTreeMap::new();
        for rel in memio::list_files_recursive(&root_dir, "").unwrap() {
            map.insert(rel.clone(), memio::abs_read(&root_dir.join(rel)));
        }
        map
    };
    let store = open_store(&fixture, &bot_id, resolver.clone());
    assert_eq!(read_records(&root_dir).len(), 1);
    assert_eq!(store.state().revision, 1);
    let snapshot_again = {
        let mut map = BTreeMap::new();
        for rel in memio::list_files_recursive(&root_dir, "").unwrap() {
            map.insert(rel.clone(), memio::abs_read(&root_dir.join(rel)));
        }
        map
    };
    assert_eq!(snapshot, snapshot_again);
    drop(store);

    // Torn trailing line without tx: truncate to last complete line and diagnose.
    memio::abs_write(
        &root_dir.join(CHANGES_FILE),
        b"{\"schema_version\":1,\"revision\":2,\"torn\":",
    );
    let original = memio::abs_read(&root_dir.join(CHANGES_FILE)).unwrap();
    // Put the valid record first, then a torn trailing line.
    let valid_line = {
        let store = open_store(&fixture, &bot_id, resolver.clone());
        changes::gap_record(
            2,
            ChangeActor::User,
            "2027-01-01".to_owned(),
            changes::content_digest(store.view().pages()),
            160,
            "test",
        )
        .to_line_string()
        .unwrap()
    };
    drop(original);
    let mut combined = valid_line.into_bytes();
    combined.extend_from_slice(b"{\"schema_version\":1,\"torn\":");
    // Keep state revision aligned for the synthetic gap line: use real open recovery instead.
    memio::abs_write(&root_dir.join(CHANGES_FILE), &combined);
    let store = open_store(&fixture, &bot_id, resolver);
    assert!(
        store
            .diagnostics()
            .iter()
            .any(|line| line.contains("changes_torn_truncated"))
    );
    let bytes = memio::abs_read(&root_dir.join(CHANGES_FILE)).unwrap();
    assert!(bytes.ends_with(b"\n"));
}

#[test]
fn corrupt_history_writes_one_gap_revision_and_invalidates_inv_mem_21() {
    // INV-MEM-21 / INV-MEM-9: corrupt/gap history conservatively advances once
    // with a semantic gap record and only the invalidated tier can be used.
    let fixture = Fixture::new("rev-corrupt-history");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    commit_add(&mut store, &msg, "facts.md", "Fact one");
    drop(store);
    let root_dir = root(&fixture, &bot_id);
    let path = root_dir.join(CHANGES_FILE);
    let mut bytes = memio::abs_read(&path).unwrap();
    bytes.extend_from_slice(b"not-json\n");
    memio::abs_write(&path, &bytes);

    let store = open_store(&fixture, &bot_id, resolver.clone());
    assert!(
        store
            .diagnostics()
            .iter()
            .any(|line| line.contains("changes.corrupt"))
    );
    assert!(
        store
            .diagnostics()
            .iter()
            .any(|line| line.contains("changes_gap"))
    );
    assert_eq!(store.state().revision, 2);
    assert!(!store.view().history_continuous());
    let block = store
        .view()
        .memory_change_block(&MemoryConfig::default(), 1, 2)
        .expect("invalidated block");
    assert_eq!(block.tier, MemoryChangeTier::Invalidated);
    assert!(block.changes.is_empty());
    assert!(block.pages.is_empty());
    assert!(block.summary.is_some());
    let text = String::from_utf8(memio::abs_read(&path).unwrap()).unwrap();
    let last =
        changes::ChangeRecord::from_line_str(text.lines().last().unwrap()).expect("gap line");
    assert_eq!(last.revision, 2);
    assert_eq!(last.from_revision, 1);
    assert_eq!(last.actor, ChangeActor::User);
    assert!(last.is_gap());
    assert!(last.changes.is_empty());
    let bytes_after = memio::abs_read(&path).unwrap();
    drop(store);

    // Reopening after the gap tail does not advance again or duplicate gap lines.
    let store = open_store(&fixture, &bot_id, resolver);
    assert_eq!(store.state().revision, 2);
    assert_eq!(memio::abs_read(&path).unwrap(), bytes_after);
    assert!(!store.view().history_continuous());
    let block = store
        .view()
        .memory_change_block(&MemoryConfig::default(), 1, 2)
        .expect("invalidated block");
    assert_eq!(block.tier, MemoryChangeTier::Invalidated);
}

#[test]
fn missing_changes_with_nonzero_revision_writes_gap_inv_mem_21() {
    // INV-MEM-21 / INV-MEM-9: missing change history with a committed revision
    // is unrecoverable; conservatively advance with gap and invalidate diffs.
    let fixture = Fixture::new("rev-missing-changes");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    commit_add(&mut store, &msg, "facts.md", "Fact one");
    drop(store);
    let root_dir = root(&fixture, &bot_id);
    memio::abs_remove(&root_dir.join(CHANGES_FILE));

    let store = open_store(&fixture, &bot_id, resolver.clone());
    assert_eq!(store.state().revision, 2);
    assert!(
        store
            .diagnostics()
            .iter()
            .any(|line| line.contains("changes_gap"))
    );
    assert!(!store.view().history_continuous());
    let block = store
        .view()
        .memory_change_block(&MemoryConfig::default(), 1, 2)
        .expect("invalidated");
    assert_eq!(block.tier, MemoryChangeTier::Invalidated);
    drop(store);
    let store = open_store(&fixture, &bot_id, resolver);
    assert_eq!(store.state().revision, 2);
}

#[test]
fn offline_hand_edit_reconciles_actor_user_or_gap_inv_mem_21() {
    // INV-MEM-21: offline logical edits reconcile as actor=user with logical
    // refs/summaries only; corrupt state/history conservatively records a gap.
    let fixture = Fixture::new("rev-offline");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    commit_add(&mut store, &msg, "rules.md", "Rule one");
    drop(store);
    let root_dir = root(&fixture, &bot_id);
    let first_line = String::from_utf8(memio::abs_read(&root_dir.join(CHANGES_FILE)).unwrap())
        .unwrap()
        .lines()
        .next()
        .unwrap()
        .to_owned();
    let before_rules =
        String::from_utf8(memio::abs_read(&root_dir.join("rules.md")).unwrap()).unwrap();
    let manual = format!(
        "{before_rules}\n## R-0002\nstatus: active\ndate: 2027-01-02\norigin: user\nevidence: {msg}\npinned: true\n\nManual rule\nmanual body secret\n"
    );
    memio::abs_write(&root_dir.join("rules.md"), manual.as_bytes());

    let store = open_store(&fixture, &bot_id, resolver.clone());
    assert!(
        store
            .diagnostics()
            .iter()
            .any(|line| line.contains("changes_reconciled"))
    );
    assert_eq!(store.state().revision, 2);
    let records = read_records(&root_dir);
    assert_eq!(records.len(), 2);
    let reconciled = &records[1];
    assert_eq!(reconciled.actor, ChangeActor::User);
    assert_eq!(reconciled.revision, 2);
    assert_eq!(reconciled.from_revision, 1);
    assert!(reconciled.changes.iter().any(|entry| {
        entry.op == ChangeOp::Added && entry.ref_id == "R-0002" && entry.summary == "Manual rule"
    }));
    let second_line = {
        let text =
            String::from_utf8(memio::abs_read(&root_dir.join(CHANGES_FILE)).unwrap()).unwrap();
        text.lines().nth(1).unwrap().to_owned()
    };
    assert!(!second_line.contains("manual body secret"));
    assert!(!second_line.contains(&fixture.home.path().to_string_lossy().into_owned()));
    assert!(
        memio::abs_read(&root_dir.join(CHANGES_FILE))
            .unwrap()
            .starts_with(first_line.as_bytes())
    );
    let block = store
        .view()
        .memory_change_block(&MemoryConfig::default(), 1, 2)
        .expect("reconciled block");
    assert_eq!(block.tier, MemoryChangeTier::Details);
    assert!(block.changes.iter().any(|entry| entry.ref_id == "R-0002"));
    drop(store);

    // Offline summary edit reconciles as an updated logical entry (actor=user).
    let text = String::from_utf8(memio::abs_read(&root_dir.join("rules.md")).unwrap()).unwrap();
    let summary_edit = text.replace("Rule one", "Rule one edited");
    assert_ne!(text, summary_edit);
    memio::abs_write(&root_dir.join("rules.md"), summary_edit.as_bytes());
    let store = open_store(&fixture, &bot_id, resolver.clone());
    assert_eq!(store.state().revision, 3);
    let reconciled2 = read_records(&root_dir).pop().unwrap();
    assert_eq!(reconciled2.actor, ChangeActor::User);
    assert!(!reconciled2.is_gap());
    assert!(reconciled2.changes.iter().any(|entry| {
        entry.op == ChangeOp::Updated
            && entry.ref_id == "R-0001"
            && entry.summary == "Rule one edited"
    }));
    let block = store
        .view()
        .memory_change_block(&MemoryConfig::default(), 2, 3)
        .expect("summary block");
    assert_eq!(block.tier, MemoryChangeTier::Details);
    drop(store);

    // Corrupt state quarantines once, conservatively advances revision with a
    // gap record, and never fabricates entry-level diffs.
    memio::abs_write(&root_dir.join("state.json"), b"{bad state");
    let store = open_store(&fixture, &bot_id, resolver);
    assert!(
        store
            .diagnostics()
            .iter()
            .any(|line| line.contains("state.corrupt"))
    );
    assert!(root_dir.join("state.corrupt").exists());
    assert_eq!(store.state().revision, 4);
    let gap = read_records(&root_dir).pop().unwrap();
    assert!(gap.is_gap());
    assert_eq!(gap.revision, 4);
    assert!(gap.changes.is_empty());
    let block = store
        .view()
        .memory_change_block(&MemoryConfig::default(), 3, 4)
        .expect("invalidated");
    assert_eq!(block.tier, MemoryChangeTier::Invalidated);
}

#[test]
fn change_block_tiers_thresholds_and_determinism_inv_mem_22() {
    // INV-MEM-22: details/files/invalidated tier selection is deterministic
    // from entry/page thresholds and bytes; blocks carry only logical refs/pages.
    let fixture = Fixture::new("rev-tiers");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(AcceptAllResolver);
    let config = MemoryConfig::default();
    let mut store = BotStore::open_with_config(
        fixture.home.path(),
        &bot_id,
        resolver.clone(),
        config.clone(),
    )
    .expect("open");
    commit_add(&mut store, &msg, "facts.md", "Fact one");
    let view = store.view();
    let block = view
        .memory_change_block(&config, 0, 1)
        .expect("details block");
    assert_eq!(block.from_revision, 0);
    assert_eq!(block.to_revision, 1);
    assert_eq!(block.tier, MemoryChangeTier::Details);
    assert_eq!(block.changes.len(), 1);
    assert_eq!(block.changes[0].ref_id, "F-0001");
    assert_eq!(block.changes[0].summary, "Fact one");
    assert!(!block.changes[0].summary.contains("full body secret tail"));
    assert!(block.pages.is_empty());
    assert_eq!(view.memory_change_block(&config, 1, 1), None);
    assert_eq!(view.memory_change_block(&config, 1, 0), None);

    // Entry threshold exceeded -> files tier with logical pages.
    let fixture2 = Fixture::new("rev-tiers-files");
    let bot2 = fixture2.bot_id();
    let msg2 = fixture2.msg_id();
    let config_files = MemoryConfig {
        change_block_detail_max_entries: 1,
        ..MemoryConfig::default()
    };
    let mut store2 = BotStore::open_with_config(
        fixture2.home.path(),
        &bot2,
        Arc::new(AcceptAllResolver),
        config_files.clone(),
    )
    .expect("open2");
    store2
        .commit(Batch::new(BatchActor::Collector).with_ops(vec![
            MemoryOp::AddEntry {
                target: PagePath::parse("facts.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![msg2.clone()],
                    "Fact one\nbody one",
                ),
            },
            MemoryOp::AddEntry {
                target: PagePath::parse("knowledge.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![msg2.clone()],
                    "Knowledge one\nbody one",
                ),
            },
        ]))
        .expect("commit2");
    let view2 = store2.view();
    let files = view2
        .memory_change_block(&config_files, 0, 1)
        .expect("files block");
    assert_eq!(files.tier, MemoryChangeTier::Files);
    assert!(files.changes.is_empty());
    assert_eq!(files.pages.len(), 2);
    assert_eq!(files.pages[0].page, "facts.md");
    assert_eq!(files.pages[1].page, "knowledge.md");
    assert!(files.summary.is_some());
    assert!(!files.pages.iter().any(|page| page.summary.is_empty()));

    // Page list threshold exceeded -> invalidated notice, still a block.
    let fixture3 = Fixture::new("rev-tiers-invalid");
    let bot3 = fixture3.bot_id();
    let msg3 = fixture3.msg_id();
    let config_small = MemoryConfig {
        change_block_detail_max_entries: 1,
        change_block_file_list_max_pages: 1,
        ..MemoryConfig::default()
    };
    let mut store3 = BotStore::open_with_config(
        fixture3.home.path(),
        &bot3,
        Arc::new(AcceptAllResolver),
        config_small.clone(),
    )
    .expect("open3");
    store3
        .commit(Batch::new(BatchActor::Collector).with_ops(vec![
            MemoryOp::AddEntry {
                target: PagePath::parse("facts.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![msg3.clone()],
                    "Fact one\nbody one",
                ),
            },
            MemoryOp::AddEntry {
                target: PagePath::parse("knowledge.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![msg3.clone()],
                    "Knowledge one\nbody one",
                ),
            },
        ]))
        .expect("commit3");
    let invalid = store3
        .view()
        .memory_change_block(&config_small, 0, 1)
        .expect("invalidated block");
    assert_eq!(invalid.tier, MemoryChangeTier::Invalidated);
    assert!(invalid.changes.is_empty());
    assert!(invalid.pages.is_empty());
    assert!(invalid.summary.is_some());
    assert!(
        !invalid
            .summary
            .as_deref()
            .unwrap()
            .contains("<agos_memory_change>")
    );

    // Byte threshold exceeded -> invalidated even if counts are small.
    let fixture4 = Fixture::new("rev-tiers-bytes");
    let bot4 = fixture4.bot_id();
    let msg4 = fixture4.msg_id();
    let config_bytes = MemoryConfig {
        change_block_max_bytes: 1,
        ..MemoryConfig::default()
    };
    let mut store4 = BotStore::open_with_config(
        fixture4.home.path(),
        &bot4,
        Arc::new(AcceptAllResolver),
        config_bytes.clone(),
    )
    .expect("open4");
    commit_add(&mut store4, &msg4, "facts.md", "Fact one");
    let invalid_bytes = store4
        .view()
        .memory_change_block(&config_bytes, 0, 1)
        .expect("invalidated bytes");
    assert_eq!(invalid_bytes.tier, MemoryChangeTier::Invalidated);

    // Summary truncation is bounded by config and applied to records and block.
    let fixture5 = Fixture::new("rev-summary-cap");
    let bot5 = fixture5.bot_id();
    let msg5 = fixture5.msg_id();
    let config_summary = MemoryConfig {
        change_block_summary_max_chars: 12,
        ..MemoryConfig::default()
    };
    let mut store5 = BotStore::open_with_config(
        fixture5.home.path(),
        &bot5,
        Arc::new(AcceptAllResolver),
        config_summary.clone(),
    )
    .expect("open5");
    commit_add(
        &mut store5,
        &msg5,
        "facts.md",
        "This summary is much longer than twelve",
    );
    let record = read_records(&root(&fixture5, &bot5)).pop().unwrap();
    assert!(record.changes[0].summary.chars().count() <= 12);
    let block5 = store5
        .view()
        .memory_change_block(&config_summary, 0, 1)
        .expect("truncated block");
    assert!(block5.changes[0].summary.chars().count() <= 12);

    // Pure unsafe-history paths always select invalidated.
    let config = MemoryConfig::default();
    assert_eq!(
        build_memory_change_block(&record_vec(&store), false, true, 1, &config, 0, 1)
            .unwrap()
            .tier,
        MemoryChangeTier::Invalidated
    );
    assert_eq!(
        build_memory_change_block(&record_vec(&store), true, false, 1, &config, 0, 1)
            .unwrap()
            .tier,
        MemoryChangeTier::Invalidated
    );
    let gap = changes::gap_record(
        1,
        ChangeActor::User,
        "2027-01-01".to_owned(),
        changes::content_digest(store.view().pages()),
        160,
        "test",
    );
    assert_eq!(
        build_memory_change_block(&[gap], true, true, 1, &config, 0, 1)
            .unwrap()
            .tier,
        MemoryChangeTier::Invalidated
    );
}

fn record_vec(store: &BotStore) -> Vec<changes::ChangeRecord> {
    store.view().change_records().to_vec()
}

#[test]
fn special_blocks_filtered_from_evidence_manifest_and_history_text_inv_mem_24() {
    // INV-MEM-24: special blocks never become evidence, pending roles, or user
    // text; memory_read_history returns them structurally and excludes them from text.
    use crate::memory::batch::EvidenceResolver;
    use crate::memory::collect::build_manifest;
    use crate::memory::evidence::HistoryEvidenceResolver;
    use crate::memory::tools::{
        HistoryPort, HistoryPortError, MemoryTools, TOOL_MEMORY_READ_HISTORY,
    };
    use agos_domain::HistorySegment;
    use agos_thread::{Ownership, TaskContext, ToolCallRequest, ToolName, ToolPolicy, ToolSource};
    use serde_json::json;

    struct FakePort {
        bot_id: agos_domain::BotId,
        thread_id: ThreadId,
        history: LogicalHistory,
    }
    impl HistoryPort for FakePort {
        fn thread_history(
            &self,
            bot_id: &agos_domain::BotId,
            thread_id: &ThreadId,
        ) -> Result<LogicalHistory, HistoryPortError> {
            if bot_id != &self.bot_id || thread_id != &self.thread_id {
                return Err(HistoryPortError::Forbidden);
            }
            Ok(self.history.clone())
        }
        fn bot_threads(
            &self,
            bot_id: &agos_domain::BotId,
        ) -> Result<Vec<ThreadId>, HistoryPortError> {
            if bot_id != &self.bot_id {
                return Err(HistoryPortError::Forbidden);
            }
            Ok(vec![self.thread_id.clone()])
        }
    }

    let fixture = Fixture::new("rev-special-filter");
    let bot_id = fixture.bot_id();
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let thread_id = ids.next_thread_id();
    let user_msg_id = ids.next_message_id();
    let user = Message::from_parts(
        user_msg_id.clone(),
        thread_id.clone(),
        MessageSource::User,
        Some(ItemType::User),
        vec![ContentBlock::text("hello user", Provenance::User)],
        true,
        "",
        None,
        Timestamp::from_unix_millis(1_700_000_000_000),
    );
    let change_block = agos_domain::SpecialBlock::new(
        SpecialPayload::MemoryChange(agos_domain::MemoryChangeBlock {
            from_revision: 0,
            to_revision: 1,
            tier: MemoryChangeTier::Details,
            changes: vec![agos_domain::MemoryChangeEntry {
                op: agos_domain::MemoryChangeOp::Added,
                ref_id: "F-0001".to_owned(),
                kind: "facts".to_owned(),
                page: "facts.md".to_owned(),
                summary: "Fact one".to_owned(),
                related: Vec::new(),
            }],
            pages: Vec::new(),
            summary: None,
        }),
        Provenance::Memory,
    )
    .expect("change special block");
    let special_id = ids.next_message_id();
    let special = Message::from_parts(
        special_id.clone(),
        thread_id.clone(),
        MessageSource::Memory,
        Some(ItemType::Synthetic),
        vec![ContentBlock::special(change_block)],
        false,
        "",
        None,
        Timestamp::from_unix_millis(1_700_000_000_000),
    );
    let segment = HistorySegment::new(
        ids.next_segment_id(),
        thread_id.clone(),
        None,
        Vec::<agos_domain::EventEnvelope>::new(),
        vec![user.clone(), special.clone()],
    );
    let history = LogicalHistory::from_segment(Arc::new(segment));
    let port: Arc<dyn HistoryPort> = Arc::new(FakePort {
        bot_id: bot_id.clone(),
        thread_id: thread_id.clone(),
        history,
    });
    let resolver = HistoryEvidenceResolver::new(Arc::clone(&port));
    assert_eq!(
        resolver.resolve(&bot_id, user_msg_id.as_str()),
        crate::memory::batch::EvidenceSource::UserOrClient
    );
    assert_eq!(
        resolver.resolve(&bot_id, special_id.as_str()),
        crate::memory::batch::EvidenceSource::AssistantOnly,
        "special blocks never resolve as user/client evidence"
    );

    // Pending manifest excludes special-block messages even if passed in message_ids.
    let manifest = build_manifest(
        thread_id.clone(),
        ids.next_turn_id(),
        vec![ids.next_turn_id()],
        user_msg_id.clone(),
        None,
        vec![user_msg_id.clone(), special_id.clone()],
        Vec::new(),
        "2027-01-01".to_owned(),
        &port.thread_history(&bot_id, &thread_id).unwrap(),
    );
    assert_eq!(manifest.messages.len(), 1);
    assert_eq!(manifest.messages[0].message_id, user_msg_id);
    assert_eq!(
        manifest.messages[0].role,
        crate::memory::state::PendingRole::User
    );

    // memory_read_history returns the special block structured, text excludes it.
    let store = open_store(&fixture, &bot_id, Arc::new(AcceptAllResolver));
    let tools = MemoryTools::new(bot_id.clone(), store.view_handle(), Arc::clone(&port));
    let ctx = TaskContext {
        bot_id: bot_id.clone(),
        thread_id: thread_id.clone(),
        origin: agos_domain::ThreadOrigin::User,
        base_priority: 128,
        durability: agos_thread::Durability::Durable,
        ownership: Ownership::BotRootDetached,
        tool_policy: ToolPolicy::All,
        task_tag: None,
        budgets: agos_thread::TaskBudgets::default(),
    };
    let call = ToolCallRequest {
        call_id: ids.next_tool_call_id(),
        turn_id: ids.next_turn_id(),
        reply_message_id: ids.next_message_id(),
        provider_call_id: None,
        tool_name: ToolName::from(TOOL_MEMORY_READ_HISTORY),
        input: serde_json::from_value::<agos_domain::JsonValue>(json!({"thread_id":"current"}))
            .unwrap(),
        idempotency_key: "hist".to_owned(),
        attempt: 1,
    };
    let execution = tools.start(call, &ctx).expect("tool execution");
    let result = execution.result.as_ref().expect("structured result");
    let value = serde_json::to_value(result).unwrap();
    let messages = value["messages"].as_array().expect("messages");
    let structured = messages
        .iter()
        .find(|message| message["id"].as_str() == Some(special_id.as_str()))
        .expect("special message included");
    assert_eq!(structured["content"][0]["type"], "special");
    assert_eq!(structured["content"][0]["kind"], "MemoryChange");
    assert_eq!(structured["content"][0]["provenance"]["kind"], "memory");
    let text = value["text"].as_str().unwrap();
    assert!(text.contains("hello user"));
    assert!(!text.contains("Fact one"));
    assert!(!text.contains("MemoryChange"));
}

#[test]
fn change_record_gap_layout_is_valid_and_roundtrips() {
    // INV-MEM-21: gap semantic records round-trip strictly and stay logical-only.
    let record = changes::gap_record(
        3,
        ChangeActor::User,
        "2027-01-01".to_owned(),
        "0123456789abcdef".to_owned(),
        160,
        "corrupt",
    );
    let line = record.to_line_string().expect("line");
    let parsed = changes::ChangeRecord::from_line_str(&line).expect("parse");
    assert_eq!(parsed, record);
    assert!(parsed.is_gap());
    assert!(parsed.changes.is_empty());
    assert_eq!(State::default().schema_version, 2);
}

#[test]
fn change_tx_missing_new_file_fails_closed_read_only_inv_mem_4_21() {
    // INV-MEM-4 / INV-MEM-21: missing change .new during recovery is fail-closed.
    let fixture = Fixture::new("rev-tx-missing-new");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    let batch = Batch::new(BatchActor::Collector)
        .with_ops(vec![MemoryOp::AddEntry {
            target: PagePath::parse("facts.md").unwrap(),
            draft: EntryDraft::new(
                "2027-01-01",
                EntryOrigin::Collect,
                vec![msg.clone()],
                "Recovered fact\nbody",
            ),
        }])
        .with_journal(sample_journal(&fixture.ids, "2027-01-01"));
    store.arm_fault(FaultPoint::AfterTxWritten);
    assert!(matches!(
        store.commit(batch).unwrap_err(),
        StoreError::InjectedCrash(FaultPoint::AfterTxWritten)
    ));
    let root_dir = root(&fixture, &bot_id);
    memio::abs_remove(&root_dir.join(format!("{CHANGES_FILE}.new")));
    drop(store);

    let mut store = open_store(&fixture, &bot_id, resolver);
    assert!(store.is_read_only());
    assert!(
        store
            .diagnostics()
            .iter()
            .any(|line| line.contains("missing .new file"))
    );
    assert!(memio::abs_exists(&root_dir.join(".tx/tx.json")));
    assert_eq!(memio::abs_read(&root_dir.join(CHANGES_FILE)).unwrap(), b"");
    let err = store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("facts.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![msg],
                    "Rejected\nbody",
                ),
            }]),
        )
        .unwrap_err();
    assert!(matches!(err, StoreError::ReadOnly(_)));
}

#[test]
fn runtime_external_modification_of_changes_file_is_detected_inv_mem_21() {
    // INV-MEM-21 / INV-MEM-4: change history participates in runtime baseline
    // external-modification checks; failed commits write nothing.
    let fixture = Fixture::new("rev-ext-changes");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let mut store = open_store(&fixture, &bot_id, resolver);
    commit_add(&mut store, &msg, "facts.md", "Fact one");
    let root_dir = root(&fixture, &bot_id);
    let changes_path = root_dir.join(CHANGES_FILE);
    let external = b"external modification\n".to_vec();
    memio::abs_write(&changes_path, &external);
    let facts_before = memio::abs_read(&root_dir.join("facts.md")).unwrap();
    let state_before = memio::abs_read(&root_dir.join("state.json")).unwrap();

    // Both content commits and state-only commits reject the external change.
    let err = store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("knowledge.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![msg.clone()],
                    "Knowledge\nbody",
                ),
            }]),
        )
        .unwrap_err();
    assert_eq!(
        err,
        StoreError::ExternalModification(CHANGES_FILE.to_owned())
    );
    let err = store
        .commit(Batch::new(BatchActor::Collector).with_state(StatePatch {
            pending: Some(Vec::new()),
            tidy: Some(TidyState {
                watermark: Some("2027-01-01".to_owned()),
                run: None,
            }),
        }))
        .unwrap_err();
    assert_eq!(
        err,
        StoreError::ExternalModification(CHANGES_FILE.to_owned())
    );
    assert_eq!(memio::abs_read(&changes_path).unwrap(), external);
    assert_eq!(
        memio::abs_read(&root_dir.join("facts.md")).unwrap(),
        facts_before
    );
    assert_eq!(
        memio::abs_read(&root_dir.join("state.json")).unwrap(),
        state_before
    );
    assert_eq!(store.state().revision, 1);
}

#[test]
fn change_history_digest_or_content_tamper_invalidates_inv_mem_21() {
    // INV-MEM-21: per-revision logical content_digest chain validation detects
    // tampered digests or tampered change content and never yields a safe diff.
    for (tag, tamper_digest) in [("digest", true), ("content", false)] {
        let fixture = Fixture::new(&format!("rev-tamper-{tag}"));
        let bot_id = fixture.bot_id();
        let msg = fixture.msg_id();
        let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
        let mut store = open_store(&fixture, &bot_id, resolver.clone());
        commit_add(&mut store, &msg, "facts.md", "Fact one");
        commit_add(&mut store, &msg, "knowledge.md", "Knowledge one");
        drop(store);
        let root_dir = root(&fixture, &bot_id);
        let mut records = read_records(&root_dir);
        assert_eq!(records.len(), 2);
        if tamper_digest {
            records[0].content_digest = "0000000000000000".to_owned();
        } else {
            records[0].changes[0].summary = "Tampered summary".to_owned();
        }
        let mut text = String::new();
        for record in &records {
            text.push_str(&record.to_line_string().unwrap());
        }
        memio::abs_write(&root_dir.join(CHANGES_FILE), text.as_bytes());

        let store = open_store(&fixture, &bot_id, resolver.clone());
        assert!(
            store
                .diagnostics()
                .iter()
                .any(|line| line.contains("changes.corrupt"))
        );
        assert!(
            store
                .diagnostics()
                .iter()
                .any(|line| line.contains("changes_gap"))
        );
        assert_eq!(store.state().revision, 3);
        assert!(!store.view().history_continuous());
        for (from, to) in [(0, 1), (0, 2), (1, 2), (2, 3)] {
            let block = store
                .view()
                .memory_change_block(&MemoryConfig::default(), from, to)
                .expect("invalidated block");
            assert_eq!(
                block.tier,
                MemoryChangeTier::Invalidated,
                "{tag} interval {from}->{to}"
            );
            assert!(block.changes.is_empty());
        }
        drop(store);
        let store = open_store(&fixture, &bot_id, resolver);
        assert_eq!(store.state().revision, 3);
        assert!(!store.view().history_continuous());
    }
}

#[test]
fn semantic_gap_followed_by_tamper_never_yields_safe_diff_inv_mem_21() {
    // INV-MEM-21: once a semantic gap exists, later tampered records cannot be
    // trusted for details/files diffs even when the interval starts after the gap.
    let fixture = Fixture::new("rev-gap-tamper");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    commit_add(&mut store, &msg, "facts.md", "Fact one");
    commit_add(&mut store, &msg, "knowledge.md", "Knowledge one");
    commit_add(&mut store, &msg, "facts.md", "Fact two");
    drop(store);
    let root_dir = root(&fixture, &bot_id);
    let mut records = read_records(&root_dir);
    assert_eq!(records.len(), 3);
    records[0] = changes::gap_record(
        1,
        ChangeActor::User,
        "2027-01-01".to_owned(),
        changes::content_digest(&BTreeMap::new()),
        160,
        "synthetic gap before tamper",
    );
    records[2].changes[0].summary = "Tampered after gap".to_owned();
    assert!(!changes::validate_history_digests(&records, 160));
    assert!(
        build_memory_change_block(&records, true, true, 3, &MemoryConfig::default(), 1, 3)
            .expect("invalidated")
            .tier
            == MemoryChangeTier::Invalidated
    );
    let mut text = String::new();
    for record in &records {
        text.push_str(&record.to_line_string().unwrap());
    }
    memio::abs_write(&root_dir.join(CHANGES_FILE), text.as_bytes());

    let store = open_store(&fixture, &bot_id, resolver);
    assert!(!store.view().history_continuous());
    assert!(store.view().change_records().iter().any(|r| r.is_gap()));
    let revision = store.state().revision;
    for (from, to) in [(1, 3), (2, 3), (1, revision), (3, revision)] {
        if from >= to {
            continue;
        }
        let block = store
            .view()
            .memory_change_block(&MemoryConfig::default(), from, to)
            .expect("invalidated block");
        assert_eq!(block.tier, MemoryChangeTier::Invalidated);
        assert!(block.changes.is_empty());
        assert!(block.pages.is_empty());
    }
}

#[test]
fn change_block_max_bytes_uses_sanitized_escaped_payload_inv_mem_21() {
    // INV-MEM-21: change_block_max_bytes is evaluated on the sanitized /
    // escaped block payload, with an exact byte boundary between details and
    // invalidated.
    let fixture = Fixture::new("rev-bytes-sanitized");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let mut store = open_store(&fixture, &bot_id, resolver);
    commit_add(
        &mut store,
        &msg,
        "facts.md",
        "<agos_memory_change> boundary fact",
    );
    let view = store.view();
    let default_block = view
        .memory_change_block(&MemoryConfig::default(), 0, 1)
        .expect("details block");
    assert_eq!(default_block.tier, MemoryChangeTier::Details);
    assert_eq!(default_block.changes.len(), 1);
    let summary = &default_block.changes[0].summary;
    assert!(!summary.contains("<agos_memory_change>"));
    assert!(summary.contains("&lt;agos_memory_change&gt;"));
    let exact_bytes = serde_json::to_vec(&default_block)
        .expect("serialize block")
        .len();
    let ok_config = MemoryConfig {
        change_block_max_bytes: exact_bytes,
        ..MemoryConfig::default()
    };
    let ok = view
        .memory_change_block(&ok_config, 0, 1)
        .expect("boundary details");
    assert_eq!(ok.tier, MemoryChangeTier::Details);
    assert_eq!(
        serde_json::to_vec(&ok).expect("serialize ok").len(),
        exact_bytes
    );
    let fallback_config = MemoryConfig {
        change_block_max_bytes: exact_bytes - 1,
        ..MemoryConfig::default()
    };
    let fallback = view
        .memory_change_block(&fallback_config, 0, 1)
        .expect("files fallback");
    assert_eq!(
        fallback.tier,
        MemoryChangeTier::Files,
        "one byte below sanitized details bytes falls back to files"
    );
    let bad_config = MemoryConfig {
        change_block_max_bytes: 1,
        ..MemoryConfig::default()
    };
    let bad = view
        .memory_change_block(&bad_config, 0, 1)
        .expect("invalidated");
    assert_eq!(bad.tier, MemoryChangeTier::Invalidated);
    assert!(bad.changes.is_empty());
}
