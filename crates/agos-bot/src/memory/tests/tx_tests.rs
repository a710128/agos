//! Redo-tx crash injection matrix and fail-closed recovery tests.
//!
//! Spec: docs/architecture/memory-store.md
//! Invariants: INV-MEM-2, INV-MEM-3, INV-MEM-4, INV-MEM-8, INV-MEM-10.

use super::test_support::*;
use crate::memory::batch::{Batch, BatchActor, EntryDraft, MemoryOp};
use crate::memory::fs as memio;
use crate::memory::journal::{journal_rel_path, read_journal_day};
use crate::memory::model::{EntryId, EntryOrigin, PagePath};
use crate::memory::store::{BotStore, FaultPoint, StoreError, TX_FILE, memory_root_for};
use agos_domain::BotId;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

fn root(fixture: &Fixture, bot_id: &BotId) -> PathBuf {
    memory_root_for(fixture.home.path(), bot_id)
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

fn fact_batch(msg: &str, summary: &str, journal: crate::memory::journal::JournalLine) -> Batch {
    Batch::new(BatchActor::Collector)
        .with_ops(vec![MemoryOp::AddEntry {
            target: PagePath::parse("facts.md").unwrap(),
            draft: EntryDraft::new(
                "2027-01-01",
                EntryOrigin::Collect,
                vec![msg.to_owned()],
                format!("{summary}\nbody"),
            ),
        }])
        .with_journal(journal)
}

fn open_with_fault(
    fixture: &Fixture,
    bot_id: &BotId,
    resolver: Arc<dyn crate::memory::batch::EvidenceResolver>,
    fault: FaultPoint,
) -> (BotStore, Batch) {
    let msg = fixture.msg_id();
    let resolver_clone = resolver.clone();
    let _ = resolver_clone;
    let mut store = open_store(fixture, bot_id, resolver);
    let journal = sample_journal(&fixture.ids, "2027-01-01");
    let batch = fact_batch(&msg, "Recovered fact", journal);
    store.arm_fault(fault);
    (store, batch)
}

#[test]
fn crash_after_new_files_leaves_no_tx_and_cleans_orphans_inv_mem_4() {
    // INV-MEM-4: crash after .new before tx recovers to the pre-commit state.
    let fixture = Fixture::new("tx-new");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(AcceptAllResolver);
    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    let root = root(&fixture, &bot_id);
    let before_facts = memio::abs_read(&root.join("facts.md")).unwrap();
    let journal = sample_journal(&fixture.ids, "2027-01-01");
    let batch = fact_batch(&msg, "Never committed", journal);
    store.arm_fault(FaultPoint::AfterNewFiles);
    let err = store.commit(batch).unwrap_err();
    assert!(matches!(
        err,
        StoreError::InjectedCrash(FaultPoint::AfterNewFiles)
    ));
    assert!(memio::abs_exists(&root.join("facts.md.new")));
    assert!(!memio::abs_exists(&root.join(TX_FILE)));
    drop(store);

    let store = open_store(&fixture, &bot_id, resolver.clone());
    assert!(
        store
            .diagnostics()
            .iter()
            .any(|line| line.contains("removed orphan temp file"))
    );
    assert!(
        !store
            .diagnostics()
            .iter()
            .any(|line| line.contains("tx_recovered"))
    );
    assert_eq!(
        memio::abs_read(&root.join("facts.md")).unwrap(),
        before_facts
    );
    assert!(
        store
            .view()
            .entry(EntryId::parse("F-0001").unwrap())
            .is_none()
    );
    assert!(!root.join(journal_rel_path("2027-01-01").unwrap()).exists());
    assert!(!memio::abs_exists(&root.join("facts.md.new")));
    drop(store);
    // Next normal commit succeeds cleanly.
    let mut store = open_store(&fixture, &bot_id, resolver);
    add_entry(&mut store, "facts.md", &msg, "Normal fact\nbody");
    assert!(
        store
            .view()
            .entry(EntryId::parse("F-0001").unwrap())
            .is_some()
    );
}

#[test]
fn crash_after_tx_rolls_forward_all_files_and_journal_inv_mem_2_4() {
    // INV-MEM-2 / INV-MEM-4: roll-forward after tx without rollback; no half batch.
    let fixture = Fixture::new("tx-after-tx");
    let bot_id = fixture.bot_id();
    let _msg = fixture.msg_id();
    let resolver = Arc::new(AcceptAllResolver);
    let (mut store, batch) = open_with_fault(
        &fixture,
        &bot_id,
        resolver.clone(),
        FaultPoint::AfterTxWritten,
    );
    let journal = batch.journal.clone().unwrap();
    let err = store.commit(batch).unwrap_err();
    assert!(matches!(
        err,
        StoreError::InjectedCrash(FaultPoint::AfterTxWritten)
    ));
    let root = root(&fixture, &bot_id);
    assert!(memio::abs_exists(&root.join(TX_FILE)));
    assert!(memio::abs_exists(&root.join("facts.md.new")));
    assert!(!store.is_read_only());
    drop(store);

    let store = open_store(&fixture, &bot_id, resolver.clone());
    assert!(
        store
            .diagnostics()
            .iter()
            .any(|line| line.contains("tx_recovered"))
    );
    assert!(!memio::abs_exists(&root.join(TX_FILE)));
    assert!(!memio::abs_exists(&root.join("facts.md.new")));
    let view = store.view();
    let entry = view.entry(EntryId::parse("F-0001").unwrap()).unwrap().1;
    assert_eq!(entry.summary(), "Recovered fact");
    assert_eq!(store.state().next_ids.facts, 2);
    let day = read_journal_day(&root, "2027-01-01").unwrap();
    assert_eq!(day.len(), 1);
    assert_eq!(day[0].root_turn_id, journal.root_turn_id);
    let recovered_snapshot = snapshot_tree(&root);
    drop(store);

    // Recovery is idempotent: reopening produces byte-identical files.
    let store = open_store(&fixture, &bot_id, resolver);
    assert_eq!(snapshot_tree(&root), recovered_snapshot);
    assert_eq!(read_journal_day(&root, "2027-01-01").unwrap().len(), 1);
    assert!(
        store
            .view()
            .entry(EntryId::parse("F-0001").unwrap())
            .is_some()
    );
}

#[test]
fn crash_between_renames_rolls_forward_remaining_files_inv_mem_4() {
    // INV-MEM-4: crash between target renames completes remaining renames forward.
    let fixture = Fixture::new("tx-between");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(AcceptAllResolver);
    let (mut store, mut batch) = open_with_fault(
        &fixture,
        &bot_id,
        resolver.clone(),
        FaultPoint::AfterRename(1),
    );
    // Add a second page so multiple renames occur.
    batch.ops.push(MemoryOp::AddEntry {
        target: PagePath::parse("knowledge.md").unwrap(),
        draft: EntryDraft::new(
            "2027-01-01",
            EntryOrigin::Collect,
            vec![msg.clone()],
            "Second page entry\nbody",
        ),
    });
    let journal = batch.journal.clone().unwrap();
    let root = root(&fixture, &bot_id);
    let err = store.commit(batch).unwrap_err();
    assert!(matches!(
        err,
        StoreError::InjectedCrash(FaultPoint::AfterRename(1))
    ));
    // Exactly one target renamed: facts.md is new, knowledge.md still old.
    assert!(memio::abs_exists(&root.join(TX_FILE)));
    let facts_text = String::from_utf8(memio::abs_read(&root.join("facts.md")).unwrap()).unwrap();
    let knowledge_text =
        String::from_utf8(memio::abs_read(&root.join("knowledge.md")).unwrap()).unwrap();
    assert!(facts_text.contains("Recovered fact"));
    assert!(!knowledge_text.contains("Second page entry"));
    drop(store);

    let store = open_store(&fixture, &bot_id, resolver);
    assert!(
        store
            .diagnostics()
            .iter()
            .any(|line| line.contains("tx_recovered"))
    );
    assert!(
        store
            .view()
            .entry(EntryId::parse("F-0001").unwrap())
            .is_some()
    );
    assert!(
        store
            .view()
            .entry(EntryId::parse("K-0001").unwrap())
            .is_some()
    );
    let day = read_journal_day(&root, "2027-01-01").unwrap();
    assert_eq!(day.len(), 1);
    assert_eq!(day[0].root_turn_id, journal.root_turn_id);
    assert_eq!(store.state().next_ids.facts, 2);
    assert_eq!(store.state().next_ids.knowledge, 2);
}

#[test]
fn crash_during_journal_half_line_completes_from_tx_inv_mem_4() {
    // INV-MEM-4: torn journal line with tx evidence is completed, not duplicated.
    let fixture = Fixture::new("tx-half");
    let bot_id = fixture.bot_id();
    let _msg = fixture.msg_id();
    let resolver = Arc::new(AcceptAllResolver);
    let (mut store, batch) = open_with_fault(
        &fixture,
        &bot_id,
        resolver.clone(),
        FaultPoint::DuringJournalHalfLine,
    );
    let journal = batch.journal.clone().unwrap();
    let err = store.commit(batch).unwrap_err();
    assert!(matches!(
        err,
        StoreError::InjectedCrash(FaultPoint::DuringJournalHalfLine)
    ));
    let root = root(&fixture, &bot_id);
    let journal_rel = journal_rel_path("2027-01-01").unwrap();
    let partial = memio::abs_read(&root.join(&journal_rel)).unwrap();
    assert!(!partial.is_empty());
    assert_ne!(partial.last(), Some(&b'\n'));
    assert!(memio::abs_exists(&root.join(TX_FILE)));
    assert!(memio::abs_exists(&root.join(format!("{journal_rel}.new"))));
    drop(store);

    let store = open_store(&fixture, &bot_id, resolver.clone());
    assert!(
        store
            .diagnostics()
            .iter()
            .any(|line| line.contains("tx_recovered"))
    );
    let day = read_journal_day(&root, "2027-01-01").unwrap();
    assert_eq!(day.len(), 1);
    assert_eq!(day[0].root_turn_id, journal.root_turn_id);
    assert!(!memio::abs_exists(&root.join(format!("{journal_rel}.new"))));
    assert!(
        store
            .view()
            .entry(EntryId::parse("F-0001").unwrap())
            .is_some()
    );
    let after = snapshot_tree(&root);
    drop(store);
    let _store = open_store(&fixture, &bot_id, resolver);
    assert_eq!(snapshot_tree(&root), after);
    assert_eq!(read_journal_day(&root, "2027-01-01").unwrap().len(), 1);
}

#[test]
fn crash_before_and_after_delete_tx_are_consistent_inv_mem_4() {
    // INV-MEM-4: crash before tx deletion recovers idempotently; crash after
    // deletion finds a fully committed disk state.
    for (tag, fault) in [
        ("tx-before-del", FaultPoint::BeforeDeleteTx),
        ("tx-after-del", FaultPoint::AfterDeleteTx),
    ] {
        let fixture = Fixture::new(tag);
        let bot_id = fixture.bot_id();
        let _msg = fixture.msg_id();
        let resolver = Arc::new(AcceptAllResolver);
        let (mut store, batch) = open_with_fault(&fixture, &bot_id, resolver.clone(), fault);
        let journal = batch.journal.clone().unwrap();
        let err = store.commit(batch).unwrap_err();
        assert!(matches!(err, StoreError::InjectedCrash(point) if point == fault));
        let root = root(&fixture, &bot_id);
        if fault == FaultPoint::BeforeDeleteTx {
            assert!(memio::abs_exists(&root.join(TX_FILE)));
        } else {
            assert!(!memio::abs_exists(&root.join(TX_FILE)));
        }
        drop(store);

        let store = open_store(&fixture, &bot_id, resolver.clone());
        let day = read_journal_day(&root, "2027-01-01").unwrap();
        assert_eq!(day.len(), 1, "journal line must not duplicate for {tag}");
        assert_eq!(day[0].root_turn_id, journal.root_turn_id);
        assert!(
            store
                .view()
                .entry(EntryId::parse("F-0001").unwrap())
                .is_some()
        );
        assert_eq!(store.state().next_ids.facts, 2);
        assert!(!memio::abs_exists(&root.join(TX_FILE)));
        drop(store);
        let store = open_store(&fixture, &bot_id, resolver);
        assert_eq!(read_journal_day(&root, "2027-01-01").unwrap().len(), 1);
        assert!(
            store
                .view()
                .entry(EntryId::parse("F-0001").unwrap())
                .is_some()
        );
    }
}

#[test]
fn missing_new_file_fails_closed_read_only_inv_mem_4_10() {
    // INV-MEM-4 / INV-MEM-10: missing .new during recovery is fail-closed read-only.
    let fixture = Fixture::new("tx-missing-new");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(AcceptAllResolver);
    let (mut store, batch) = open_with_fault(
        &fixture,
        &bot_id,
        resolver.clone(),
        FaultPoint::AfterTxWritten,
    );
    let err = store.commit(batch).unwrap_err();
    assert!(matches!(
        err,
        StoreError::InjectedCrash(FaultPoint::AfterTxWritten)
    ));
    let root = root(&fixture, &bot_id);
    let before_facts = memio::abs_read(&root.join("facts.md")).unwrap();
    memio::abs_remove(&root.join("facts.md.new"));
    drop(store);

    let mut store = open_store(&fixture, &bot_id, resolver);
    assert!(store.is_read_only());
    assert!(
        store
            .diagnostics()
            .iter()
            .any(|line| line.contains("missing .new"))
    );
    assert_eq!(
        memio::abs_read(&root.join("facts.md")).unwrap(),
        before_facts
    );
    assert!(memio::abs_exists(&root.join(TX_FILE)));
    let err = store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("facts.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![msg],
                    "Rejected write\nbody",
                ),
            }]),
        )
        .unwrap_err();
    assert!(matches!(err, StoreError::ReadOnly(_)));
}

#[test]
fn external_modification_during_recovery_is_not_overwritten_inv_mem_4() {
    // INV-MEM-4: target externally modified during recovery -> fail-closed, no overwrite.
    let fixture = Fixture::new("tx-ext-rec");
    let bot_id = fixture.bot_id();
    let _msg = fixture.msg_id();
    let resolver = Arc::new(AcceptAllResolver);
    let (mut store, batch) = open_with_fault(
        &fixture,
        &bot_id,
        resolver.clone(),
        FaultPoint::AfterTxWritten,
    );
    let err = store.commit(batch).unwrap_err();
    assert!(matches!(
        err,
        StoreError::InjectedCrash(FaultPoint::AfterTxWritten)
    ));
    let root = root(&fixture, &bot_id);
    let external = b"# Facts\nExternal hand edit\n".to_vec();
    memio::abs_write(&root.join("facts.md"), &external);
    drop(store);

    let store = open_store(&fixture, &bot_id, resolver);
    assert!(store.is_read_only());
    assert!(
        store
            .diagnostics()
            .iter()
            .any(|line| line.contains("external modification"))
    );
    assert_eq!(memio::abs_read(&root.join("facts.md")).unwrap(), external);
    assert!(memio::abs_exists(&root.join(TX_FILE)));
}

#[test]
fn corrupt_tx_fails_closed_read_only_inv_mem_4() {
    // INV-MEM-4: corrupt tx record -> fail-closed read-only diagnostic.
    let fixture = Fixture::new("tx-corrupt");
    let bot_id = fixture.bot_id();
    let _msg = fixture.msg_id();
    let resolver = Arc::new(AcceptAllResolver);
    let (mut store, batch) = open_with_fault(
        &fixture,
        &bot_id,
        resolver.clone(),
        FaultPoint::AfterTxWritten,
    );
    let err = store.commit(batch).unwrap_err();
    assert!(matches!(
        err,
        StoreError::InjectedCrash(FaultPoint::AfterTxWritten)
    ));
    let root = root(&fixture, &bot_id);
    memio::abs_write(&root.join(TX_FILE), b"{corrupt");
    let before_facts = memio::abs_read(&root.join("facts.md")).unwrap();
    drop(store);

    let mut store = open_store(&fixture, &bot_id, resolver);
    assert!(store.is_read_only());
    assert!(
        store
            .diagnostics()
            .iter()
            .any(|line| line.contains("tx_corrupt"))
    );
    assert_eq!(
        memio::abs_read(&root.join("facts.md")).unwrap(),
        before_facts
    );
    let err = store.commit(Batch::new(BatchActor::Collector)).unwrap_err();
    assert!(matches!(err, StoreError::ReadOnly(_)));
}

#[test]
fn runtime_external_modification_rejected_before_writes_inv_mem_3_4() {
    // INV-MEM-3 / INV-MEM-4: runtime external edits are rejected with zero writes.
    let fixture = Fixture::new("tx-runtime-ext");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(AcceptAllResolver);
    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    add_entry(&mut store, "facts.md", &msg, "First\nbody");
    let root = root(&fixture, &bot_id);
    memio::abs_append(&root.join("facts.md"), b"\nExternal note\n");
    let before = snapshot_tree(&root);
    let err = store
        .commit(
            Batch::new(BatchActor::Collector)
                .with_ops(vec![MemoryOp::AddEntry {
                    target: PagePath::parse("facts.md").unwrap(),
                    draft: EntryDraft::new(
                        "2027-01-02",
                        EntryOrigin::Collect,
                        vec![msg.clone()],
                        "Second\nbody",
                    ),
                }])
                .with_journal(sample_journal(&fixture.ids, "2027-01-02")),
        )
        .unwrap_err();
    assert!(matches!(err, StoreError::ExternalModification(path) if path == "facts.md"));
    assert_eq!(snapshot_tree(&root), before);
    assert!(!root.join(journal_rel_path("2027-01-02").unwrap()).exists());
    drop(store);

    // Reopening accepts the offline hand edit and keeps protection metadata.
    let store = open_store(&fixture, &bot_id, resolver.clone());
    assert_eq!(store.state().next_ids.facts, 2);
    let view = store.view();
    let entry = view.entry(EntryId::parse("F-0001").unwrap()).unwrap().1;
    assert_eq!(entry.summary(), "First");
    drop(store);

    // External journal modification between commits is rejected.
    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    let day1 = sample_journal(&fixture.ids, "2027-01-03");
    store
        .commit(Batch::new(BatchActor::Collector).with_journal(day1))
        .expect("journal day1");
    let journal_path = root.join(journal_rel_path("2027-01-03").unwrap());
    memio::abs_append(&journal_path, b"{\"external\":true}\n");
    let before_journal = memio::abs_read(&journal_path).unwrap();
    let err = store
        .commit(
            Batch::new(BatchActor::Collector)
                .with_journal(sample_journal(&fixture.ids, "2027-01-03")),
        )
        .unwrap_err();
    assert!(matches!(err, StoreError::ExternalModification(path) if path.starts_with("journal/")));
    assert_eq!(memio::abs_read(&journal_path).unwrap(), before_journal);
    drop(store);

    // External state.json modification is rejected.
    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    let state_path = root.join("state.json");
    let state_before = memio::abs_read(&state_path).unwrap();
    let mut modified = state_before.clone();
    modified.extend_from_slice(b"  ");
    memio::abs_write(&state_path, &modified);
    let err = store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("facts.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-04",
                    EntryOrigin::Collect,
                    vec![msg],
                    "Blocked\nbody",
                ),
            }]),
        )
        .unwrap_err();
    assert!(matches!(err, StoreError::ExternalModification(path) if path == "state.json"));
    assert_eq!(memio::abs_read(&state_path).unwrap(), modified);
    let _ = resolver;
}

#[test]
fn offline_hand_edit_protection_applies_after_reopen_inv_mem_7() {
    // INV-MEM-7: offline hand-edited origin=user/pinned entries are protected on reopen.
    let fixture = Fixture::new("tx-hand-edit");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(AcceptAllResolver);
    let store = open_store(&fixture, &bot_id, resolver.clone());
    drop(store);
    let root = root(&fixture, &bot_id);
    let hand = format!(
        "# Rules\n\n## R-0001\nstatus: active\ndate: 2027-01-01\norigin: user\nevidence: {msg}\npinned: false\n\nHand rule\nhand body\n"
    );
    memio::abs_write(&root.join("rules.md"), hand.as_bytes());
    let mut store = open_store(&fixture, &bot_id, resolver);
    let id = EntryId::parse("R-0001").unwrap();
    assert_eq!(store.view().entry(id).unwrap().1.origin, EntryOrigin::User);
    let before = snapshot_tree(&root);
    let err = store
        .commit(Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::ArchiveEntry { id }]))
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::Plan(crate::memory::batch::PlanError::ProtectedEntry(_))
    ));
    assert_eq!(snapshot_tree(&root), before);
}

#[test]
fn open_existing_journal_day_external_modification_and_new_day_creation_rejected_inv_mem_4_11() {
    // INV-MEM-4 / INV-MEM-11: open establishes baselines for existing journal
    // day files; runtime modification/creation is rejected without overwrite.
    let fixture = Fixture::new("tx-journal-open-baseline");
    let bot_id = fixture.bot_id();
    let resolver = Arc::new(AcceptAllResolver);
    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    let first = sample_journal(&fixture.ids, "2027-01-01");
    store
        .commit(Batch::new(BatchActor::Collector).with_journal(first.clone()))
        .expect("seed journal day");
    drop(store);
    let root_dir = root(&fixture, &bot_id);
    let day_path = root_dir.join(journal_rel_path("2027-01-01").unwrap());
    let seeded = memio::abs_read(&day_path).unwrap();

    // Reopen: existing day file baseline is established at open even before
    // this instance writes any journal line.
    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    memio::abs_append(&day_path, b"{\"external\":true}\n");
    let modified = memio::abs_read(&day_path).unwrap();
    assert_ne!(modified, seeded);
    let err = store
        .commit(
            Batch::new(BatchActor::Collector)
                .with_journal(sample_journal(&fixture.ids, "2027-01-01")),
        )
        .unwrap_err();
    assert!(
        matches!(err, StoreError::ExternalModification(ref path) if path.starts_with("journal/")),
        "{err:?}"
    );
    assert_eq!(memio::abs_read(&day_path).unwrap(), modified);
    assert_eq!(read_journal_day(&root_dir, "2027-01-01").unwrap().len(), 1);
    drop(store);

    // A new journal day file appearing externally during runtime is rejected.
    let mut store = open_store(&fixture, &bot_id, resolver);
    let new_day_path = root_dir.join(journal_rel_path("2027-03-01").unwrap());
    let external_line = sample_journal(&fixture.ids, "2027-03-01")
        .to_line_string()
        .unwrap();
    memio::abs_write(&new_day_path, external_line.as_bytes());
    let err = store
        .commit(
            Batch::new(BatchActor::Collector)
                .with_journal(sample_journal(&fixture.ids, "2027-03-01")),
        )
        .unwrap_err();
    assert!(
        matches!(err, StoreError::ExternalModification(ref path) if path.starts_with("journal/")),
        "{err:?}"
    );
    assert_eq!(
        memio::abs_read(&new_day_path).unwrap(),
        external_line.as_bytes()
    );
    drop(store);

    // Offline journal file existing before open can still be appended to.
    let fixture2 = Fixture::new("tx-journal-offline");
    let bot2 = fixture2.bot_id();
    let resolver2 = Arc::new(AcceptAllResolver);
    let store = open_store(&fixture2, &bot2, resolver2.clone());
    drop(store);
    let root2 = root(&fixture2, &bot2);
    let offline_path = root2.join(journal_rel_path("2027-02-01").unwrap());
    let offline_line = sample_journal(&fixture2.ids, "2027-02-01")
        .to_line_string()
        .unwrap();
    memio::abs_write(&offline_path, offline_line.as_bytes());
    let mut store = open_store(&fixture2, &bot2, resolver2);
    let second = sample_journal(&fixture2.ids, "2027-02-01");
    store
        .commit(Batch::new(BatchActor::Collector).with_journal(second))
        .expect("append to offline existing day");
    assert_eq!(read_journal_day(&root2, "2027-02-01").unwrap().len(), 2);
}
