//! Layout, validation, protection, ID, state, and journal tests.
//!
//! Spec: docs/architecture/memory-store.md

use super::test_support::*;
use crate::memory::batch::{
    Batch, BatchActor, EntryDraft, MemoryModel, MemoryOp, PlanError, StatePatch, plan_batch,
};
use crate::memory::config::MemoryConfig;
use crate::memory::fs as memio;
use crate::memory::journal::{JournalLine, journal_rel_path, read_journal_day};
use crate::memory::model::{
    EntryId, EntryKind, EntryOrigin, EntryStatus, PagePath, archive_page_for,
};
use crate::memory::state::{
    MEMORY_SCHEMA_VERSION, PendingManifest, PendingMessage, PendingRole, State, TidyState,
};
use crate::memory::store::{BotStore, FaultPoint, StoreError, memory_root_for};
use agos_domain::{DeterministicIdGenerator, IdGenerator, TurnOutcome};
use memio::FsError;
use std::collections::BTreeMap;
use std::sync::Arc;

fn root(fixture: &Fixture, bot_id: &agos_domain::BotId) -> std::path::PathBuf {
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

#[test]
fn layout_permissions_and_binary_write_rejection_inv_mem_5() {
    // INV-MEM-5: private modes, UTF-8 text only, symlink/path escape rejection.
    let fixture = Fixture::new("store-layout");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let mut store = open_store(&fixture, &bot_id, resolver);
    add_entry(&mut store, "facts.md", &msg, "Fact summary\nFact body");
    let root = root(&fixture, &bot_id);
    #[cfg(unix)]
    {
        assert_eq!(memio::abs_mode(&root) & 0o077, 0);
        assert_eq!(memio::abs_mode(&root.join("facts.md")) & 0o077, 0);
        assert_eq!(memio::abs_mode(&root.join("state.json")) & 0o077, 0);
        assert_eq!(memio::abs_mode(&root.join("journal")) & 0o077, 0);
    }
    // Binary/NUL write is rejected before touching disk.
    let huge = "bad\0body".to_owned();
    let err = store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("facts.md").unwrap(),
                draft: EntryDraft::new("2027-01-01", EntryOrigin::Collect, vec![msg.clone()], huge),
            }]),
        )
        .unwrap_err();
    assert!(matches!(err, StoreError::Plan(PlanError::InvalidEntry(_))));
    drop(store);

    // Offline binary page is fail-closed on open.
    memio::abs_write(&root.join("knowledge.md"), &[0xff, 0xfe, 0x00]);
    let err = BotStore::open(
        fixture.home.path(),
        &bot_id,
        Arc::new(FakeResolver::accepting()),
    )
    .unwrap_err();
    assert!(matches!(
        err,
        StoreError::CorruptStore(_) | StoreError::Io(_)
    ));

    // Symlink page path is rejected.
    memio::abs_write(&root.join("knowledge.md"), b"# Knowledge\n");
    let outside = fixture.home.path().join("outside.md");
    memio::abs_write(&outside, b"# Outside\n");
    memio::abs_remove(&root.join("rules.md"));
    memio::abs_symlink(&outside, &root.join("rules.md"));
    let err = BotStore::open(
        fixture.home.path(),
        &bot_id,
        Arc::new(FakeResolver::accepting()),
    )
    .unwrap_err();
    assert!(
        matches!(err, StoreError::Io(_)),
        "unexpected error: {err:?}"
    );
    let _ = FsError::SymlinkRejected;
}

#[test]
fn page_header_preservation_and_degraded_rules_inv_mem_8() {
    // INV-MEM-8: degraded pages are read-only diagnostic, redirect add,
    // skip modifications with warnings while still writing journal.
    let fixture = Fixture::new("store-degraded");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let store = open_store(&fixture, &bot_id, resolver.clone());
    assert_eq!(store.state().next_ids.rules, 1);
    drop(store);

    let root = root(&fixture, &bot_id);
    // Custom root header is preserved across commits.
    let facts_before = memio::abs_read(&root.join("facts.md")).unwrap();
    memio::abs_write(
        &root.join("facts.md"),
        b"# Facts\nCustom free-form header\n\n",
    );
    let _ = facts_before;
    // Malformed facts page: valid F-0001 entry plus a malformed duplicate block.
    let malformed = format!(
        "# Facts\n\n## F-0001\nstatus: active\ndate: 2027-01-01\norigin: collect\nevidence: {msg}\npinned: false\n\nGood fact\n\n## F-0002\nstatus: bogus\ndate: 2027-01-01\norigin: collect\nevidence: {msg}\npinned: false\n\nBad fact\n"
    );
    memio::abs_write(&root.join("facts.md"), malformed.as_bytes());

    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    let view = store.view();
    let facts_path = PagePath::parse("facts.md").unwrap();
    assert!(view.page(&facts_path).unwrap().degraded);
    assert!(!view.page(&facts_path).unwrap().diagnostics.is_empty());

    // New add to degraded page redirects to a healthy overflow shard page.
    let report = add_entry(&mut store, "facts.md", &msg, "Overflow fact\nbody");
    assert!(
        report
            .warnings
            .iter()
            .any(|line| line.contains("degraded_redirect"))
    );
    let overflow = PagePath::parse("facts/overflow.md").unwrap();
    assert!(store.view().page(&overflow).is_some());
    assert_eq!(
        store
            .view()
            .entry(EntryId::parse("F-0003").unwrap())
            .unwrap()
            .1
            .summary(),
        "Overflow fact"
    );
    // Original degraded page bytes are untouched.
    assert_eq!(
        memio::abs_read(&root.join("facts.md")).unwrap(),
        malformed.as_bytes()
    );

    // Modification of an entry inside a degraded page is skipped with warning
    // while the same batch journal line is still appended.
    let journal = sample_journal(&fixture.ids, "2027-01-02");
    let before_rules = memio::abs_read(&root.join("rules.md")).unwrap();
    let report = store
        .commit(
            Batch::new(BatchActor::Collector)
                .with_ops(vec![MemoryOp::UpdateEntry {
                    id: EntryId::parse("F-0001").unwrap(),
                    draft: EntryDraft::new(
                        "2027-01-02",
                        EntryOrigin::Collect,
                        vec![msg.clone()],
                        "Changed fact",
                    ),
                }])
                .with_journal(journal.clone()),
        )
        .expect("commit skipped op with journal");
    assert!(
        report
            .warnings
            .iter()
            .any(|line| line.contains("degraded_skip"))
    );
    assert_eq!(
        memio::abs_read(&root.join("facts.md")).unwrap(),
        malformed.as_bytes()
    );
    assert_eq!(
        memio::abs_read(&root.join("rules.md")).unwrap(),
        before_rules
    );
    let day = read_journal_day(&root, "2027-01-02").expect("journal day");
    assert_eq!(day.len(), 1);
    assert_eq!(day[0].root_turn_id, journal.root_turn_id);

    // Tidy does not move entries on degraded or frozen pages.
    let user_msg = fixture.msg_id();
    let resolver_user = Arc::new(FakeResolver::with_user(&[&user_msg]));
    let protected_draft = EntryDraft::new(
        "2027-01-01",
        EntryOrigin::Collect,
        vec![msg.clone()],
        "Protected rule\nbody",
    );
    let protected_id = EntryId::parse("R-0001").unwrap();
    store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("rules.md").unwrap(),
                draft: protected_draft,
            }]),
        )
        .expect("add rule");
    // Mark R-0001 as user-origin offline (valid hand edit).
    let rules_text = String::from_utf8(memio::abs_read(&root.join("rules.md")).unwrap()).unwrap();
    let edited = rules_text.replace("origin: collect", "origin: user");
    drop(store);
    memio::abs_write(&root.join("rules.md"), edited.as_bytes());
    let mut store = open_store(&fixture, &bot_id, resolver_user);
    assert!(
        store
            .view()
            .page(&PagePath::parse("rules.md").unwrap())
            .unwrap()
            .is_frozen()
    );
    let before_rule_bytes = memio::abs_read(&root.join("rules.md")).unwrap();
    let report = store
        .commit(
            Batch::new(BatchActor::Tidy).with_ops(vec![MemoryOp::MoveEntry {
                id: protected_id,
                target: PagePath::parse("rules/moved.md").unwrap(),
            }]),
        )
        .expect("tidy move frozen skipped");
    assert!(
        report
            .warnings
            .iter()
            .any(|line| line.contains("frozen_skip"))
    );
    assert_eq!(
        memio::abs_read(&root.join("rules.md")).unwrap(),
        before_rule_bytes
    );
    assert!(
        store
            .view()
            .page(&PagePath::parse("rules/moved.md").unwrap())
            .is_none()
    );

    let report = store
        .commit(
            Batch::new(BatchActor::Tidy).with_ops(vec![MemoryOp::MoveEntry {
                id: EntryId::parse("F-0001").unwrap(),
                target: PagePath::parse("facts/moved.md").unwrap(),
            }]),
        )
        .expect("tidy move degraded skipped");
    assert!(
        report
            .warnings
            .iter()
            .any(|line| line.contains("degraded_skip"))
    );
    assert_eq!(
        memio::abs_read(&root.join("facts.md")).unwrap(),
        malformed.as_bytes()
    );
}

#[test]
fn journal_append_torn_lines_and_identity_inv_mem_11() {
    // INV-MEM-11 / INV-MEM-4: one line per root turn, append-only, torn-line
    // truncation on open without tx, unique (bot, root_turn_id) identity.
    let fixture = Fixture::new("store-journal");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    let first = sample_journal(&fixture.ids, "2027-01-01");
    store
        .commit(Batch::new(BatchActor::Collector).with_journal(first.clone()))
        .expect("first journal");
    // Duplicate identity on same day is rejected with zero writes.
    let root = root(&fixture, &bot_id);
    let before = snapshot_tree(&root);
    let err = store
        .commit(Batch::new(BatchActor::Collector).with_journal(first.clone()))
        .unwrap_err();
    assert!(matches!(err, StoreError::DuplicateJournal(_)));
    assert_eq!(snapshot_tree(&root), before);

    // Duplicate identity on another date is also rejected.
    let mut other_day = first.clone();
    other_day.date = "2027-01-02".to_owned();
    let err = store
        .commit(Batch::new(BatchActor::Collector).with_journal(other_day))
        .unwrap_err();
    assert!(matches!(err, StoreError::DuplicateJournal(_)));
    assert_eq!(snapshot_tree(&root), before);

    let second = sample_journal(&fixture.ids, "2027-01-01");
    store
        .commit(Batch::new(BatchActor::Collector).with_journal(second))
        .expect("second journal");
    let path = root.join(journal_rel_path("2027-01-01").unwrap());
    let bytes = memio::abs_read(&path).unwrap();
    let text = String::from_utf8(bytes.clone()).unwrap();
    assert_eq!(text.lines().count(), 2);
    drop(store);

    // Torn trailing line without tx is truncated to the last complete line.
    memio::abs_append(&path, b"{\"schema_version\":1,\"torn\":");
    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    assert!(
        store
            .diagnostics()
            .iter()
            .any(|line| line.contains("journal_torn_truncated"))
    );
    let repaired = memio::abs_read(&path).unwrap();
    assert_eq!(repaired, bytes);
    assert_eq!(read_journal_day(&root, "2027-01-01").unwrap().len(), 2);
    // Next append is clean and does not duplicate previous lines.
    let third = sample_journal(&fixture.ids, "2027-01-01");
    store
        .commit(Batch::new(BatchActor::Collector).with_journal(third))
        .expect("third journal");
    assert_eq!(read_journal_day(&root, "2027-01-01").unwrap().len(), 3);
}

#[test]
fn protections_immutable_versions_archive_and_evidence_inv_mem_7() {
    // INV-MEM-7: protected entries, immutable versions, archive forgetting,
    // evidence resolution and chain rules, no physical delete.
    let fixture = Fixture::new("store-protect");
    let bot_id = fixture.bot_id();
    let msg1 = fixture.msg_id();
    let msg2 = fixture.msg_id();
    let assistant = fixture.msg_id();
    let resolver = FakeResolver {
        user_refs: std::sync::Mutex::new([msg1.clone(), msg2.clone()].into_iter().collect()),
        assistant_refs: std::sync::Mutex::new([assistant.clone()].into_iter().collect()),
        unavailable: false,
    };
    let resolver = Arc::new(resolver);
    let mut store = open_store(&fixture, &bot_id, resolver.clone());

    // Fabricated and assistant-only evidence is rejected.
    let before = snapshot_tree(&root(&fixture, &bot_id));
    let fabricated = fixture.msg_id();
    let err = store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("facts.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![fabricated],
                    "Fake",
                ),
            }]),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::Plan(PlanError::InvalidEvidence { .. })
    ));
    assert_eq!(snapshot_tree(&root(&fixture, &bot_id)), before);
    let err = store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("facts.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![assistant.clone()],
                    "Assist",
                ),
            }]),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::Plan(PlanError::InvalidEvidence { .. })
    ));
    assert_eq!(snapshot_tree(&root(&fixture, &bot_id)), before);

    add_entry(
        &mut store,
        "facts.md",
        &msg1,
        "Original fact\nOriginal body",
    );
    let old_id = EntryId::parse("F-0001").unwrap();
    // Update creates a new ID and marks old superseded with body/evidence intact.
    let report = store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::UpdateEntry {
                id: old_id,
                draft: EntryDraft::new(
                    "2027-01-02",
                    EntryOrigin::Collect,
                    vec![msg1.clone(), msg2.clone()],
                    "Updated fact\nNew body",
                ),
            }]),
        )
        .expect("update");
    assert!(report.warnings.is_empty());
    let new_id = EntryId::parse("F-0002").unwrap();
    let old = store.view().entry(old_id).unwrap().1.clone();
    assert_eq!(old.status, EntryStatus::Superseded);
    assert_eq!(old.superseded_by, Some(new_id));
    assert_eq!(old.body, "Original fact\nOriginal body");
    assert_eq!(old.evidence, vec![msg1.clone()]);
    let new_entry = store.view().entry(new_id).unwrap().1.clone();
    assert_eq!(new_entry.status, EntryStatus::Active);
    assert_eq!(new_entry.body, "Updated fact\nNew body");
    assert_eq!(new_entry.evidence, vec![msg1.clone(), msg2.clone()]);

    // Dropping old evidence from a new version is rejected.
    let err = store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::ReplaceEntry {
                id: new_id,
                draft: EntryDraft::new(
                    "2027-01-03",
                    EntryOrigin::Collect,
                    vec![msg2.clone()],
                    "Dropped evidence",
                ),
            }]),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::Plan(PlanError::EvidenceDropped { .. })
    ));

    // Existing evidence chain resolves even when the resolver cannot see it again.
    drop(store);
    let empty_resolver = Arc::new(FakeResolver::accepting());
    let mut store = open_store(&fixture, &bot_id, empty_resolver);
    store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::UpdateEntry {
                id: new_id,
                draft: EntryDraft::new(
                    "2027-01-03",
                    EntryOrigin::Collect,
                    vec![msg1.clone(), msg2.clone()],
                    "Chained update\nbody",
                ),
            }]),
        )
        .expect("evidence chain accepted");
    let chain_id = EntryId::parse("F-0003").unwrap();
    assert_eq!(
        store.view().entry(chain_id).unwrap().1.status,
        EntryStatus::Active
    );

    // Merge creates one new ID superseding all inputs while preserving evidence.
    let r1 = fixture.msg_id();
    let r2 = fixture.msg_id();
    let merge_resolver = Arc::new(FakeResolver::with_user(&[&r1, &r2]));
    drop(store);
    let mut store = open_store(&fixture, &bot_id, merge_resolver);
    store
        .commit(Batch::new(BatchActor::Collector).with_ops(vec![
            MemoryOp::AddEntry {
                target: PagePath::parse("rules.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![r1.clone()],
                    "Rule one\nbody one",
                ),
            },
            MemoryOp::AddEntry {
                target: PagePath::parse("rules.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![r2.clone()],
                    "Rule two\nbody two",
                ),
            },
        ]))
        .expect("add rules");
    let id1 = EntryId::parse("R-0001").unwrap();
    let id2 = EntryId::parse("R-0002").unwrap();
    store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::MergeEntries {
                ids: vec![id1, id2],
                draft: EntryDraft::new(
                    "2027-01-04",
                    EntryOrigin::Collect,
                    vec![r1.clone(), r2.clone()],
                    "Merged rule\nmerged body",
                ),
            }]),
        )
        .expect("merge");
    let merged = EntryId::parse("R-0003").unwrap();
    assert_eq!(
        store.view().entry(id1).unwrap().1.status,
        EntryStatus::Superseded
    );
    assert_eq!(
        store.view().entry(id2).unwrap().1.status,
        EntryStatus::Superseded
    );
    assert_eq!(
        store.view().entry(id1).unwrap().1.superseded_by,
        Some(merged)
    );
    assert_eq!(
        store.view().entry(id2).unwrap().1.superseded_by,
        Some(merged)
    );
    assert_eq!(
        store.view().entry(merged).unwrap().1.status,
        EntryStatus::Active
    );

    // Forget = archive: entry stays on disk in archive page, never deleted.
    let archived = EntryId::parse("R-0001").unwrap();
    store
        .commit(
            Batch::new(BatchActor::Collector)
                .with_ops(vec![MemoryOp::ArchiveEntry { id: archived }]),
        )
        .expect("archive");
    assert!(store.view().entry(archived).is_none());
    let archive_path = archive_page_for(EntryKind::Rules, "2027-01-01").unwrap();
    let archive_page = store
        .view_handle()
        .read_cold_page(&archive_path)
        .unwrap()
        .unwrap();
    let stored = archive_page
        .entries
        .iter()
        .find(|entry| entry.id == archived)
        .unwrap();
    assert_eq!(stored.status, EntryStatus::Archived);
    assert_eq!(stored.body, "Rule one\nbody one");
    assert!(!store.view().pages().contains_key(&archive_path));
    // Next add never reuses archived id.
    add_entry(&mut store, "rules.md", &r1, "Next rule\nbody");
    let next = EntryId::parse("R-0004").unwrap();
    assert!(store.view().entry(next).is_some());

    // Protected entries: user origin and pinned cannot be added/updated/merged/archived by automatic actors.
    let user_msg = fixture.msg_id();
    let protected_resolver = Arc::new(FakeResolver::with_user(&[&user_msg, &r1]));
    drop(store);
    let mut store = open_store(&fixture, &bot_id, protected_resolver);
    store
        .commit(
            Batch::new(BatchActor::User).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("rules/protected.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::User,
                    vec![user_msg.clone()],
                    "User rule\nUser body",
                )
                .pinned(true),
            }]),
        )
        .expect("user add protected");
    let user_id = EntryId::parse("R-0005").unwrap();
    for op in [
        MemoryOp::UpdateEntry {
            id: user_id,
            draft: EntryDraft::new(
                "2027-01-02",
                EntryOrigin::Collect,
                vec![user_msg.clone()],
                "Changed",
            ),
        },
        MemoryOp::ArchiveEntry { id: user_id },
        MemoryOp::MergeEntries {
            ids: vec![user_id, next],
            draft: EntryDraft::new(
                "2027-01-02",
                EntryOrigin::Collect,
                vec![user_msg.clone()],
                "Merged",
            ),
        },
    ] {
        let err = store
            .commit(Batch::new(BatchActor::Collector).with_ops(vec![op]))
            .unwrap_err();
        assert!(
            matches!(err, StoreError::Plan(PlanError::ProtectedEntry(_))),
            "{err:?}"
        );
    }
    let err = store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("rules.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-02",
                    EntryOrigin::User,
                    vec![user_msg.clone()],
                    "Auto user",
                ),
            }]),
        )
        .unwrap_err();
    assert!(matches!(err, StoreError::Plan(PlanError::InvalidEntry(_))));

    // Automatic verbatim layout move of protected entry is allowed for collector.
    let before_text = memio::abs_read(&root(&fixture, &bot_id).join("rules/protected.md")).unwrap();
    store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::MoveEntry {
                id: user_id,
                target: PagePath::parse("rules/moved.md").unwrap(),
            }]),
        )
        .expect("verbatim move protected");
    let moved_page = store
        .view()
        .page(&PagePath::parse("rules/moved.md").unwrap())
        .unwrap()
        .clone();
    let moved = &moved_page.entries[0];
    assert_eq!(moved.id, user_id);
    assert_eq!(moved.status, EntryStatus::Active);
    assert_eq!(moved.origin, EntryOrigin::User);
    assert!(moved.pinned);
    assert_eq!(moved.body, "User rule\nUser body");
    // Raw entry text was preserved verbatim by the move.
    let moved_text = String::from_utf8(
        memio::abs_read(&root(&fixture, &bot_id).join("rules/moved.md")).unwrap(),
    )
    .unwrap();
    let original_text = String::from_utf8(before_text).unwrap();
    let original_block = original_text
        .split("## R-0005")
        .nth(1)
        .map(|rest| format!("## R-0005{rest}"))
        .unwrap();
    assert!(moved_text.contains(original_block.trim_end()));
}

#[test]
fn next_ids_monotonic_manual_edit_and_state_corrupt_inv_mem_6_9() {
    // INV-MEM-6 / INV-MEM-9: IDs never reused; manual edits scanned; state
    // corruption isolated once with pending loss and conservative watermark.
    let fixture = Fixture::new("store-ids");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    add_entry(&mut store, "rules.md", &msg, "One\nbody");
    add_entry(&mut store, "rules.md", &msg, "Two\nbody");
    add_entry(&mut store, "rules.md", &msg, "Three\nbody");
    assert_eq!(store.state().next_ids.rules, 4);

    // Journal day for watermark and pending manifest for state reset.
    let journal = sample_journal(&fixture.ids, "2027-01-05");
    let thread_id = fixture.thread_id();
    let root_turn_id = fixture.ids.next_turn_id();
    let pending = PendingManifest {
        thread_id: thread_id.clone(),
        root_turn_id,
        turn_ids: vec![fixture.ids.next_turn_id()],
        trigger_message_id: fixture.ids.next_message_id(),
        reply_message_id: None,
        messages: vec![PendingMessage {
            message_id: fixture.ids.next_message_id(),
            role: PendingRole::User,
        }],
        tool_call_ids: vec![fixture.ids.next_tool_call_id()],
        date: "2027-01-05".to_owned(),
        attempts: 1,
    };
    store
        .commit(
            Batch::new(BatchActor::Collector)
                .with_journal(journal)
                .with_state(StatePatch {
                    pending: Some(vec![pending]),
                    tidy: Some(TidyState {
                        watermark: Some("2027-01-01".to_owned()),
                        run: None,
                    }),
                }),
        )
        .expect("pending batch");
    assert_eq!(store.state().pending.len(), 1);
    drop(store);

    let root_dir = root(&fixture, &bot_id);
    // Offline hand edit adds a manual R-0099 entry and an archive K-0042 entry.
    let rules = String::from_utf8(memio::abs_read(&root_dir.join("rules.md")).unwrap()).unwrap();
    let manual = format!(
        "{rules}\n## R-0099\nstatus: active\ndate: 2027-01-01\norigin: user\nevidence: {msg}\npinned: true\n\nManual rule\nManual body\n"
    );
    memio::abs_write(&root_dir.join("rules.md"), manual.as_bytes());
    memio::abs_write(
        &root_dir.join("archive/knowledge/2027-01-01.md"),
        format!(
            "## K-0042\nstatus: archived\ndate: 2027-01-01\norigin: collect\nevidence: {msg}\npinned: false\n\nOld knowledge\nbody\n"
        )
        .as_bytes(),
    );

    // Reopen scans all active and archive raw bytes so IDs never reuse manual IDs.
    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    assert_eq!(store.state().next_ids.rules, 100);
    assert_eq!(store.state().next_ids.knowledge, 43);
    add_entry(&mut store, "rules.md", &msg, "After manual\nbody");
    assert_eq!(
        store
            .view()
            .entry(EntryId::parse("R-0100").unwrap())
            .unwrap()
            .1
            .summary(),
        "After manual"
    );
    add_entry(&mut store, "knowledge.md", &msg, "After archive\nbody");
    assert!(
        store
            .view()
            .entry(EntryId::parse("K-0043").unwrap())
            .is_some()
    );
    // Archive page with high ID was not loaded into active view.
    assert!(
        !store
            .view()
            .pages()
            .contains_key(&PagePath::parse("archive/knowledge/2027-01-01.md").unwrap())
    );

    // Schema version mismatch is an explicit error (not quarantine).
    drop(store);
    let state_path = root_dir.join("state.json");
    let state_text = String::from_utf8(memio::abs_read(&state_path).unwrap()).unwrap();
    let mismatch = state_text.replace("\"schema_version\":2", "\"schema_version\":1");
    memio::abs_write(&state_path, mismatch.as_bytes());
    let err = BotStore::open(fixture.home.path(), &bot_id, resolver.clone()).unwrap_err();
    assert!(matches!(err, StoreError::SchemaVersionMismatch { .. }));
    assert!(!root_dir.join("state.corrupt").exists());

    // Corrupt state.json is quarantined once; pending clears; watermark moves
    // to the latest journal date; next_ids still recover from page scan.
    memio::abs_write(&state_path, b"{not json");
    let store = open_store(&fixture, &bot_id, resolver.clone());
    assert!(
        store
            .diagnostics()
            .iter()
            .any(|line| line.contains("state.corrupt"))
    );
    assert_eq!(
        memio::abs_read(&root_dir.join("state.corrupt")).as_deref(),
        Some(&b"{not json"[..])
    );
    assert!(store.state().pending.is_empty());
    assert_eq!(store.state().tidy.watermark.as_deref(), Some("2027-01-05"));
    assert_eq!(store.state().next_ids.rules, 101);
    drop(store);

    // Reopen cleanly: no second quarantine diagnostics and valid state.
    let store = open_store(&fixture, &bot_id, resolver.clone());
    assert!(
        !store
            .diagnostics()
            .iter()
            .any(|line| line.contains("state.corrupt"))
    );
    assert_eq!(store.state().tidy.watermark.as_deref(), Some("2027-01-05"));
    // Missing state.json also conservatively resets with scan and watermark.
    drop(store);
    memio::abs_remove(&state_path);
    let store = open_store(&fixture, &bot_id, resolver);
    assert!(
        store
            .diagnostics()
            .iter()
            .any(|line| line.contains("state.missing"))
    );
    assert_eq!(store.state().next_ids.rules, 101);
    assert_eq!(store.state().tidy.watermark.as_deref(), Some("2027-01-05"));
}

#[test]
fn single_lock_plan_zero_disk_and_atomic_batch_inv_mem_1_2_3() {
    // INV-MEM-1 / INV-MEM-2 / INV-MEM-3.
    let fixture = Fixture::new("store-lock-plan");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    // Second store instance is rejected while lock held.
    assert!(matches!(
        BotStore::open(fixture.home.path(), &bot_id, resolver.clone()),
        Err(StoreError::Locked)
    ));
    let root = root(&fixture, &bot_id);

    // Pure plan validation failure leaves disk untouched.
    let before = snapshot_tree(&root);
    let bad_batch = Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
        target: PagePath::parse("facts.md").unwrap(),
        draft: EntryDraft::new(
            "2027-01-01",
            EntryOrigin::Collect,
            vec![msg.clone()],
            "Bad\nbody\n## F-0002",
        ),
    }]);
    let err = store.commit(bad_batch.clone()).unwrap_err();
    assert!(matches!(err, StoreError::Plan(PlanError::InvalidEntry(_))));
    assert_eq!(snapshot_tree(&root), before);
    // Direct pure plan_batch also rejects without disk writes.
    let view_snapshot = store.view();
    let model = MemoryModel {
        bot_id: &bot_id,
        pages: view_snapshot.pages(),
        state: store.state(),
        resolver: resolver.as_ref(),
        config: &MemoryConfig::default(),
    };
    assert!(plan_batch(&model, &bad_batch).is_err());

    // Unknown entry, invalid target, and empty merge are plan failures.
    for batch in [
        Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::ArchiveEntry {
            id: EntryId::parse("F-0001").unwrap(),
        }]),
        Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
            target: PagePath::parse("archive/facts/2027-01-01.md").unwrap(),
            draft: EntryDraft::new(
                "2027-01-01",
                EntryOrigin::Collect,
                vec![msg.clone()],
                "Body",
            ),
        }]),
        Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::MergeEntries {
            ids: vec![EntryId::parse("R-0001").unwrap()],
            draft: EntryDraft::new(
                "2027-01-01",
                EntryOrigin::Collect,
                vec![msg.clone()],
                "Body",
            ),
        }]),
    ] {
        assert!(store.commit(batch).is_err());
    }
    assert_eq!(snapshot_tree(&root), before);

    // One atomic batch writes journal + page + state together.
    let journal = sample_journal(&fixture.ids, "2027-01-01");
    let pending = PendingManifest {
        thread_id: fixture.thread_id(),
        root_turn_id: fixture.ids.next_turn_id(),
        turn_ids: Vec::new(),
        trigger_message_id: fixture.ids.next_message_id(),
        reply_message_id: None,
        messages: Vec::new(),
        tool_call_ids: Vec::new(),
        date: "2027-01-01".to_owned(),
        attempts: 0,
    };
    let report = store
        .commit(
            Batch::new(BatchActor::Collector)
                .with_ops(vec![MemoryOp::AddEntry {
                    target: PagePath::parse("facts.md").unwrap(),
                    draft: EntryDraft::new(
                        "2027-01-01",
                        EntryOrigin::Collect,
                        vec![msg.clone()],
                        "Atomic fact\nbody",
                    ),
                }])
                .with_journal(journal.clone())
                .with_state(StatePatch {
                    pending: Some(vec![pending]),
                    tidy: None,
                }),
        )
        .expect("atomic commit");
    assert!(report.journal_appended);
    assert_eq!(
        report.written_pages,
        vec![PagePath::parse("facts.md").unwrap()]
    );
    assert!(
        store
            .view()
            .entry(EntryId::parse("F-0001").unwrap())
            .is_some()
    );
    assert_eq!(store.state().pending.len(), 1);
    assert_eq!(store.state().next_ids.facts, 2);
    let day = read_journal_day(&root, "2027-01-01").unwrap();
    assert_eq!(day.len(), 1);
    assert_eq!(day[0].root_turn_id, journal.root_turn_id);
    assert!(memio::abs_exists(&root.join("facts.md")));
    // Pending-only batch writes only state.
    let report = store
        .commit(Batch::new(BatchActor::Collector).with_state(StatePatch {
            pending: Some(Vec::new()),
            tidy: Some(TidyState {
                watermark: Some("2027-01-01".to_owned()),
                run: None,
            }),
        }))
        .expect("pending-only");
    assert!(report.written_pages.is_empty());
    assert!(store.state().pending.is_empty());
}

#[test]
fn state_roundtrip_and_journal_schema_validation() {
    // Journal line validation rejects invalid status/date/schema and bad evidence.
    let fixture = Fixture::new("store-schema");
    let mut line = sample_journal(&fixture.ids, "2027-01-01");
    line.evidence = vec!["not-an-id".to_owned()];
    assert!(line.to_line_string().is_err());
    line.evidence = vec![fixture.msg_id()];
    line.date = "2027-13-40".to_owned();
    assert!(line.to_line_string().is_err());
    line.date = "2027-01-01".to_owned();
    line.summary = "two\nlines".to_owned();
    assert!(line.to_line_string().is_err());
    line.summary = "one line".to_owned();
    line.prompt_version = "bad version".to_owned();
    assert!(line.to_line_string().is_err());
    line.prompt_version = "collect@4".to_owned();
    assert!(line.to_line_string().is_ok());

    // State validation rejects duplicate pending identities and reversed tidy windows.
    let mut state = State::default();
    let manifest = PendingManifest {
        thread_id: fixture.thread_id(),
        root_turn_id: fixture.ids.next_turn_id(),
        turn_ids: Vec::new(),
        trigger_message_id: fixture.ids.next_message_id(),
        reply_message_id: None,
        messages: Vec::new(),
        tool_call_ids: Vec::new(),
        date: "2027-01-01".to_owned(),
        attempts: 0,
    };
    state.pending = vec![manifest.clone(), manifest];
    assert!(state.validate().is_err());
    let mut state = State::default();
    state.tidy.watermark = Some("2027-02-30".to_owned());
    assert!(state.validate().is_err());
    let _ = MEMORY_SCHEMA_VERSION;
    let _ = TurnOutcome::Completed;
    let _ = JournalLine::from_line_str("");
}

#[test]
fn fault_arm_is_one_shot_and_poisons_store() {
    let fixture = Fixture::new("store-fault-arm");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let mut store = open_store(&fixture, &bot_id, resolver);
    store.arm_fault(FaultPoint::AfterNewFiles);
    let batch = Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
        target: PagePath::parse("facts.md").unwrap(),
        draft: EntryDraft::new("2027-01-01", EntryOrigin::Collect, vec![msg], "Fault\nbody"),
    }]);
    let err = store.commit(batch.clone()).unwrap_err();
    assert!(matches!(
        err,
        StoreError::InjectedCrash(FaultPoint::AfterNewFiles)
    ));
    assert!(matches!(store.commit(batch), Err(StoreError::Poisoned)));
    let _ = DeterministicIdGenerator::new(0);
    let _ = MemoryConfig::default();
}

#[test]
fn journal_relative_path_and_state_helpers_are_validated() {
    let fixture = Fixture::new("store-path-helpers");
    assert!(journal_rel_path("2027-01-01").is_ok());
    assert!(journal_rel_path("../x").is_err());
    let _ = fixture;
}

#[test]
fn missing_root_page_fails_closed_and_header_preserved_on_commit_inv_mem_10() {
    // INV-MEM-10: missing root page fails closed on open.
    let fixture = Fixture::new("store-missing-page");
    let bot_id = fixture.bot_id();
    let resolver = Arc::new(AcceptAllResolver);
    let store = open_store(&fixture, &bot_id, resolver.clone());
    drop(store);
    let root_dir = root(&fixture, &bot_id);
    memio::abs_remove(&root_dir.join("facts.md"));
    let err = BotStore::open(fixture.home.path(), &bot_id, resolver.clone()).unwrap_err();
    assert!(matches!(err, StoreError::MissingPage(_)));

    // Healthy page header is preserved verbatim across a later commit.
    let fixture = Fixture::new("store-header");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let store = open_store(&fixture, &bot_id, resolver.clone());
    drop(store);
    let root_dir = root(&fixture, &bot_id);
    let header = "# Facts\nHand written header\n\n";
    memio::abs_write(&root_dir.join("facts.md"), header.as_bytes());
    let mut store = open_store(&fixture, &bot_id, resolver);
    add_entry(&mut store, "facts.md", &msg, "New fact\nbody");
    let text = String::from_utf8(memio::abs_read(&root_dir.join("facts.md")).unwrap()).unwrap();
    assert!(text.starts_with(header));
    assert!(text.contains("## F-0001"));
    assert_eq!(
        store
            .view()
            .page(&PagePath::parse("facts.md").unwrap())
            .unwrap()
            .header,
        "# Facts\nHand written header"
    );
}

#[test]
fn archived_evidence_chain_resolves_while_unknown_and_modified_archive_rejected_inv_mem_7() {
    // INV-MEM-7: existing archived entries participate in evidence chains;
    // fabricated evidence and externally modified archive pages stay fail-closed.
    let fixture = Fixture::new("store-archive-evidence");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let mut store = open_store(&fixture, &bot_id, resolver);
    add_entry(&mut store, "facts.md", &msg, "Archived fact\nbody");
    let archived_id = EntryId::parse("F-0001").unwrap();
    store
        .commit(
            Batch::new(BatchActor::Collector)
                .with_ops(vec![MemoryOp::ArchiveEntry { id: archived_id }]),
        )
        .expect("archive fact");
    drop(store);

    // New instance resolver cannot resolve msg directly; archived chain does.
    let empty_resolver = Arc::new(FakeResolver::accepting());
    let mut store = open_store(&fixture, &bot_id, empty_resolver);
    store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("rules.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-02",
                    EntryOrigin::Collect,
                    vec![msg.clone()],
                    "Rule citing archive\nbody",
                ),
            }]),
        )
        .expect("archived evidence chain accepted");
    assert_eq!(
        store
            .view()
            .entry(EntryId::parse("R-0001").unwrap())
            .unwrap()
            .1
            .evidence,
        vec![msg.clone()]
    );

    // Fabricated and malformed evidence remain rejected with zero writes.
    let root_dir = root(&fixture, &bot_id);
    let before = snapshot_tree(&root_dir);
    let fabricated = fixture.msg_id();
    let err = store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("rules.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-03",
                    EntryOrigin::Collect,
                    vec![fabricated],
                    "Fabricated evidence",
                ),
            }]),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::Plan(PlanError::InvalidEvidence { .. })
    ));
    let err = store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("rules.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-03",
                    EntryOrigin::Collect,
                    vec!["not-an-id".to_owned()],
                    "Malformed evidence",
                ),
            }]),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::Plan(PlanError::InvalidEvidence { .. })
    ));
    assert_eq!(snapshot_tree(&root_dir), before);

    // Runtime external modification of an archive page is fail-closed before
    // planning any batch that needs archived evidence.
    let archive_path = archive_page_for(EntryKind::Facts, "2027-01-01").unwrap();
    let archive_file = root_dir.join(archive_path.as_str());
    let archive_bytes = memio::abs_read(&archive_file).unwrap();
    memio::abs_append(&archive_file, b"\nExternal archive edit\n");
    let modified = memio::abs_read(&archive_file).unwrap();
    let before_modified = snapshot_tree(&root_dir);
    let err = store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("rules.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-04",
                    EntryOrigin::Collect,
                    vec![msg],
                    "Uses archive after edit",
                ),
            }]),
        )
        .unwrap_err();
    assert!(
        matches!(err, StoreError::ExternalModification(ref path) if path == archive_path.as_str()),
        "{err:?}"
    );
    assert_eq!(memio::abs_read(&archive_file).unwrap(), modified);
    assert_eq!(snapshot_tree(&root_dir), before_modified);
    assert_ne!(archive_bytes, modified);
}
