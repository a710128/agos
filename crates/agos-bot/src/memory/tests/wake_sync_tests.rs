//! Wake-sync/context hook tests for `MemoryChangeBlock`, skip paths, and
//! derivation from latest block or thread baseline.
//!
//! Spec: docs/architecture/memory-store.md, docs/architecture/memory-retrieval.md
//! Invariants: INV-MEM-22, INV-MEM-23, INV-MEM-24.

use crate::memory::batch::{Batch, BatchActor, EntryDraft, MemoryOp};
use crate::memory::config::MemoryConfig;
use crate::memory::fs as memio;
use crate::memory::model::{EntryOrigin, PagePath};
use crate::memory::store::BotStore;
use crate::memory::subsystem::MemorySubsystem;
use agos_domain::{
    BotId, ContentBlock, DeterministicIdGenerator, HistorySegment, IdGenerator, ItemType,
    LogicalHistory, RootTurnKey, SpecialBlock, SpecialPayload, ThreadId, ThreadOrigin, Timestamp,
    TurnSettled,
};
use agos_model::{MockDriver, MockScript, ModelDriver};
use agos_thread::plugin_hooks::{ThreadInfoView, ThreadLifecycleEvent, ThreadVisibility};
use agos_thread::{
    BoxedTask, DeadlineToken, Durability, GateOutcome, HistorySource, HistorySourceError, HookHost,
    HostError, Ownership, SpawnError, SpecialBlockProposal, SpecialBoundary, TaskSpec,
};
use std::sync::Arc;

struct StubHost {
    ids: DeterministicIdGenerator,
    driver: Arc<dyn ModelDriver>,
}
impl StubHost {
    fn new() -> Self {
        Self {
            ids: DeterministicIdGenerator::new(1_700_000_000_000),
            driver: Arc::new(MockDriver::new(MockScript::new(Vec::new()))),
        }
    }
}
impl HookHost for StubHost {
    fn spawn_task_thread(&self, _spec: TaskSpec) -> Result<ThreadId, HostError> {
        Err(HostError::Invalid("stub".to_owned()))
    }
    fn wake_thread(&self, _id: &ThreadId, _input: agos_thread::WakeInput) -> Result<(), HostError> {
        Err(HostError::Invalid("stub".to_owned()))
    }
    fn interrupt_thread(&self, _id: &ThreadId) -> Result<bool, HostError> {
        Ok(false)
    }
    fn retire_thread(&self, _id: &ThreadId) -> Result<(), HostError> {
        Ok(())
    }
    fn complete_turn_gate(
        &self,
        _id: &ThreadId,
        _g: &agos_domain::GateId,
        _o: GateOutcome,
    ) -> Result<(), HostError> {
        Ok(())
    }
    fn thread_history(
        &self,
        _bot: &BotId,
        _id: &ThreadId,
        _q: agos_domain::HistoryQuery,
    ) -> Result<agos_domain::HistorySnapshot, HostError> {
        Err(HostError::NotFound)
    }
    fn background_driver(&self) -> Arc<dyn ModelDriver> {
        Arc::clone(&self.driver)
    }
    fn schedule_deadline(&self, _t: DeadlineToken, _at: Timestamp) -> Result<(), HostError> {
        Ok(())
    }
    fn cancel_deadline(&self, _t: &DeadlineToken) -> Result<(), HostError> {
        Ok(())
    }
    fn spawn_blocking(&self, _f: BoxedTask) -> Result<(), SpawnError> {
        Ok(())
    }
    fn now(&self) -> Timestamp {
        Timestamp::from_unix_millis(1_700_000_000_000)
    }
    fn ids(&self) -> &dyn IdGenerator {
        &self.ids
    }
}

struct StubHistory;
impl HistorySource for StubHistory {
    fn thread_history(
        &self,
        _bot_id: &BotId,
        _thread_id: &ThreadId,
    ) -> Result<LogicalHistory, HistorySourceError> {
        Err(HistorySourceError::Unavailable("stub".to_owned()))
    }
    fn settled_turns(&self, _bot_id: &BotId) -> Result<Vec<TurnSettled>, HistorySourceError> {
        Ok(Vec::new())
    }
}

struct AcceptAllResolver;
impl crate::memory::batch::EvidenceResolver for AcceptAllResolver {
    fn resolve(&self, _bot_id: &BotId, _evidence: &str) -> crate::memory::batch::EvidenceSource {
        crate::memory::batch::EvidenceSource::UserOrClient
    }
}

struct Setup {
    home: memio::TempHome,
    host: Arc<StubHost>,
    memory: MemorySubsystem,
    bot_id: BotId,
}
impl Setup {
    fn new(tag: &str, config: MemoryConfig, entries: usize, pre_open: bool) -> Self {
        let home = memio::TempHome::new(tag);
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let bot_id = ids.next_bot_id();
        let msg = ids.next_message_id().to_string();
        let mut store = BotStore::open_with_config(
            home.path(),
            &bot_id,
            Arc::new(AcceptAllResolver),
            config.clone(),
        )
        .expect("seed store");
        let mut ops = Vec::new();
        if entries >= 1 {
            ops.push(MemoryOp::AddEntry {
                target: PagePath::parse("facts.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![msg.clone()],
                    "Fact one\nbody secret sentinel",
                ),
            });
        }
        if entries >= 2 {
            ops.push(MemoryOp::AddEntry {
                target: PagePath::parse("knowledge.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![msg.clone()],
                    "Knowledge one\nbody secret sentinel",
                ),
            });
        }
        if !ops.is_empty() {
            store
                .commit(Batch::new(BatchActor::Collector).with_ops(ops))
                .expect("seed commit");
        }
        drop(store);
        let host = Arc::new(StubHost::new());
        let memory = MemorySubsystem::new(
            config,
            home.path().to_path_buf(),
            Arc::clone(&host) as Arc<dyn HookHost>,
            Arc::new(StubHistory),
        )
        .expect("subsystem");
        if pre_open {
            memory.runtime().bot_created(&bot_id).expect("open bot");
        }
        Self {
            home,
            host,
            memory,
            bot_id,
        }
    }

    fn wake_ctx(
        &self,
        origin: ThreadOrigin,
        thread_id: ThreadId,
        history: LogicalHistory,
    ) -> agos_thread::WakeCtx {
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let trigger = ids.next_message_id();
        agos_thread::WakeCtx {
            bot_id: self.bot_id.clone(),
            thread_id: thread_id.clone(),
            root: RootTurnKey {
                thread_id: thread_id.clone(),
                trigger_message_id: trigger.clone(),
            },
            trigger_message_id: trigger,
            task_tag: None,
            task_context: agos_thread::TaskContext {
                bot_id: self.bot_id.clone(),
                thread_id,
                origin,
                base_priority: 128,
                durability: Durability::Durable,
                ownership: Ownership::BotRootDetached,
                tool_policy: agos_thread::ToolPolicy::All,
                task_tag: None,
                budgets: agos_thread::TaskBudgets::default(),
            },
            history,
            delivered_message_ids: Vec::new(),
            core_state: Default::default(),
        }
    }
}

fn thread_info(bot_id: &BotId, thread_id: &ThreadId) -> ThreadInfoView {
    ThreadInfoView {
        bot_id: bot_id.clone(),
        thread_id: thread_id.clone(),
        title: None,
        parent: None,
        priority: 128,
        origin: ThreadOrigin::User,
        durability: Durability::Durable,
        ownership: Ownership::BotRootDetached,
        task_tag: None,
        visibility: ThreadVisibility::Public,
        fork_source: None,
        fork_restore: None,
        created_by_plugin: None,
        active: true,
        current_root_trigger: None,
        is_internal: false,
        is_user_thread: true,
    }
}

fn history_with_proposal(thread_id: &ThreadId, proposal: &SpecialBlockProposal) -> LogicalHistory {
    let ids = DeterministicIdGenerator::new(1_700_000_000_200);
    let block = SpecialBlock::new(proposal.payload.clone(), proposal.provenance.clone())
        .expect("canonical block");
    let message = agos_domain::Message::from_parts(
        ids.next_message_id(),
        thread_id.clone(),
        proposal.source.clone(),
        Some(ItemType::Synthetic),
        vec![ContentBlock::special(block)],
        false,
        "",
        None,
        Timestamp::from_unix_millis(1_700_000_000_200),
    );
    let segment = HistorySegment::new(
        ids.next_segment_id(),
        thread_id.clone(),
        None,
        Arc::<[agos_domain::EventEnvelope]>::from([]),
        Arc::from([message]),
    );
    LogicalHistory::from_head(Some(Arc::new(segment)))
}

#[test]
fn wake_sync_selects_change_block_and_skips_after_history_advance_inv_mem_22() {
    // INV-MEM-22: wake sync derives the sync position from the latest
    // canonical MemoryChange block (or baseline) and emits one change block.
    let setup = Setup::new("wake-change", MemoryConfig::default(), 2, true);
    let thread_id = DeterministicIdGenerator::new(1_700_000_000_000).next_thread_id();
    let hook = setup.memory.context_hooks().remove(0);
    let ctx = setup.wake_ctx(
        ThreadOrigin::User,
        thread_id.clone(),
        LogicalHistory::from_head(None),
    );
    let first = hook.special_proposals(&ctx, SpecialBoundary::WakeSync);
    assert_eq!(first.len(), 1);
    let SpecialPayload::MemoryChange(block) = &first[0].payload else {
        panic!("expected MemoryChange payload");
    };
    assert_eq!(block.from_revision, 0);
    assert!(block.to_revision >= 1);

    // Once the block is part of readonly history the same revision is caught up.
    let advanced = setup.wake_ctx(
        ThreadOrigin::User,
        thread_id.clone(),
        history_with_proposal(&thread_id, &first[0]),
    );
    assert!(
        hook.special_proposals(&advanced, SpecialBoundary::WakeSync)
            .is_empty()
    );
}

#[test]
fn wake_sync_skips_automated_unavailable_and_unopened_bot_inv_mem_22_23() {
    // INV-MEM-22 / INV-MEM-23: only writable User chat threads on an open Bot
    // run wake sync; automated/internal or unopened Bot produce no proposal.
    let unopened = Setup::new("wake-unopened", MemoryConfig::default(), 1, false);
    let thread_id = DeterministicIdGenerator::new(1_700_000_000_000).next_thread_id();
    let hook = unopened.memory.context_hooks().remove(0);
    let ctx = unopened.wake_ctx(
        ThreadOrigin::User,
        thread_id.clone(),
        LogicalHistory::from_head(None),
    );
    assert!(
        hook.special_proposals(&ctx, SpecialBoundary::WakeSync)
            .is_empty()
    );
    drop(hook);

    let setup = Setup::new("wake-automated", MemoryConfig::default(), 1, true);
    let hook = setup.memory.context_hooks().remove(0);
    let automated = setup.wake_ctx(
        ThreadOrigin::Automated,
        thread_id.clone(),
        LogicalHistory::from_head(None),
    );
    assert!(
        hook.special_proposals(&automated, SpecialBoundary::WakeSync)
            .is_empty()
    );
    let user = setup.wake_ctx(
        ThreadOrigin::User,
        thread_id,
        LogicalHistory::from_head(None),
    );
    assert_eq!(
        hook.special_proposals(&user, SpecialBoundary::WakeSync)
            .len(),
        1
    );
}

#[test]
fn lifecycle_records_thread_baseline_for_new_roots_inv_mem_23() {
    // INV-MEM-23: a new User root records the Bot's current revision baseline
    // in the plugin directory, so it starts caught up without backfill.
    let setup = Setup::new("wake-baseline", MemoryConfig::default(), 1, true);
    let ids = DeterministicIdGenerator::new(1_700_000_000_050);
    let thread_id = ids.next_thread_id();
    let hook = setup.memory.context_hooks().remove(0);
    hook.on_legacy_thread_lifecycle(
        ThreadLifecycleEvent::Creating,
        &thread_info(&setup.bot_id, &thread_id),
    );
    assert_eq!(
        setup.memory.thread_baseline(&setup.bot_id, &thread_id),
        Some(1)
    );
    let ctx = setup.wake_ctx(
        ThreadOrigin::User,
        thread_id,
        LogicalHistory::from_head(None),
    );
    assert!(
        hook.special_proposals(&ctx, SpecialBoundary::WakeSync)
            .is_empty()
    );
}

#[test]
fn inv_mem_18_inv_mem_20_inv_thr_10_memory_context_marker_body_sanitized_and_reused() {
    // INV-MEM-18 / INV-MEM-20 / INV-THR-10: memory content containing canonical
    // special markers is sanitized before rendering; unchanged context body is
    // compared against the latest canonical MemoryContext block and reused.
    let home = memio::TempHome::new("wake-context-marker");
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let bot_id = ids.next_bot_id();
    let msg = ids.next_message_id().to_string();
    let mut marker_body = String::from("Fact with markers:");
    for marker in agos_domain::ALL_SPECIAL_MARKERS {
        let inner = &marker[1..marker.len() - 1];
        marker_body.push(' ');
        marker_body.push_str(marker);
        marker_body.push_str(&format!("</{inner}>"));
    }
    let mut store = BotStore::open_with_config(
        home.path(),
        &bot_id,
        Arc::new(AcceptAllResolver),
        MemoryConfig::default(),
    )
    .expect("seed store");
    store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("facts.md").unwrap(),
                draft: EntryDraft::new("2027-01-01", EntryOrigin::Collect, vec![msg], marker_body),
            }]),
        )
        .expect("seed commit");
    drop(store);
    let host = Arc::new(StubHost::new());
    let memory = MemorySubsystem::new(
        MemoryConfig::default(),
        home.path().to_path_buf(),
        Arc::clone(&host) as Arc<dyn HookHost>,
        Arc::new(StubHistory),
    )
    .expect("subsystem");
    memory.runtime().bot_created(&bot_id).expect("open bot");
    let setup = Setup {
        home,
        host,
        memory,
        bot_id,
    };
    let hook = setup.memory.context_hooks().remove(0);
    let thread_id = DeterministicIdGenerator::new(1_700_000_000_100).next_thread_id();
    let empty = setup.wake_ctx(
        ThreadOrigin::User,
        thread_id.clone(),
        LogicalHistory::from_head(None),
    );
    let proposals1 = hook.special_proposals(&empty, SpecialBoundary::FirstModelRequest);
    assert_eq!(proposals1.len(), 1);
    let SpecialPayload::MemoryContext(payload) = &proposals1[0].payload else {
        panic!("expected MemoryContext payload");
    };
    for marker in agos_domain::ALL_SPECIAL_MARKERS {
        assert!(
            !payload.body.contains(marker),
            "raw marker {marker} leaked into MemoryContext body"
        );
        let inner = &marker[1..marker.len() - 1];
        assert!(!payload.body.contains(&format!("</{inner}>")));
    }
    assert!(payload.body.contains("&lt;agos_memory_recall&gt;"));

    let history = history_with_proposal(&thread_id, &proposals1[0]);
    let second = setup.wake_ctx(ThreadOrigin::User, thread_id, history);
    assert!(
        hook.special_proposals(&second, SpecialBoundary::FirstModelRequest)
            .is_empty(),
        "unchanged cleaned MemoryContext body must not append another block"
    );
}

#[test]
fn inv_thr_10_inv_mem_22_memory_change_summary_with_marker_does_not_stall_wake_sync() {
    // INV-THR-10 / INV-MEM-22: an entry summary containing the outer
    // MemoryChange marker is sanitized so wake sync still emits one valid
    // change block and the raw marker never appears twice.
    let home = memio::TempHome::new("wake-marker-summary");
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let bot_id = ids.next_bot_id();
    let msg = ids.next_message_id().to_string();
    let mut store = BotStore::open_with_config(
        home.path(),
        &bot_id,
        Arc::new(AcceptAllResolver),
        MemoryConfig::default(),
    )
    .expect("seed store");
    store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("facts.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![msg],
                    "<agos_memory_change> headline\nbody secret sentinel",
                ),
            }]),
        )
        .expect("seed commit");
    drop(store);
    let host = Arc::new(StubHost::new());
    let memory = MemorySubsystem::new(
        MemoryConfig::default(),
        home.path().to_path_buf(),
        Arc::clone(&host) as Arc<dyn HookHost>,
        Arc::new(StubHistory),
    )
    .expect("subsystem");
    memory.runtime().bot_created(&bot_id).expect("open bot");
    let setup = Setup {
        home,
        host,
        memory,
        bot_id,
    };
    let hook = setup.memory.context_hooks().remove(0);
    let thread_id = DeterministicIdGenerator::new(1_700_000_000_100).next_thread_id();
    let ctx = setup.wake_ctx(
        ThreadOrigin::User,
        thread_id.clone(),
        LogicalHistory::from_head(None),
    );
    let proposals = hook.special_proposals(&ctx, SpecialBoundary::WakeSync);
    assert_eq!(proposals.len(), 1);
    let SpecialPayload::MemoryChange(block) = &proposals[0].payload else {
        panic!("expected MemoryChange payload");
    };
    if let Some(summary) = &block.summary {
        assert!(!summary.contains("<agos_memory_change>"));
    }
    assert!(
        block
            .changes
            .iter()
            .all(|change| !change.summary.contains("<agos_memory_change>"))
    );
    let canonical = agos_domain::SpecialBlock::new(
        proposals[0].payload.clone(),
        proposals[0].provenance.clone(),
    )
    .expect("proposal validates");
    let rendered = agos_model::render_special(&canonical).expect("renders");
    assert_eq!(rendered.matches("<agos_memory_change>").count(), 1);
    let advanced = setup.wake_ctx(
        ThreadOrigin::User,
        thread_id.clone(),
        history_with_proposal(&thread_id, &proposals[0]),
    );
    assert!(
        hook.special_proposals(&advanced, SpecialBoundary::WakeSync)
            .is_empty(),
        "latest canonical change block advances the sync position"
    );
}

#[test]
fn inv_mem_22_inv_thr_10_memory_change_existing_interval_skips_block_and_advances_state() {
    // INV-MEM-22 / INV-THR-10: an existing MemoryChange interval in readonly
    // history suppresses a duplicate block and advances the derived sync
    // position without any metadata key or core ledger/state entry.
    let setup = Setup::new("wake-existing-change", MemoryConfig::default(), 2, true);
    let hook = setup.memory.context_hooks().remove(0);
    let thread_id = DeterministicIdGenerator::new(1_700_000_000_100).next_thread_id();
    let ctx = setup.wake_ctx(
        ThreadOrigin::User,
        thread_id.clone(),
        LogicalHistory::from_head(None),
    );
    let first = hook.special_proposals(&ctx, SpecialBoundary::WakeSync);
    assert_eq!(first.len(), 1);
    let SpecialPayload::MemoryChange(block) = &first[0].payload else {
        panic!("expected MemoryChange payload");
    };
    let current = block.to_revision;
    assert_eq!(block.from_revision, 0);
    assert!(current >= 1);
    let advanced = setup.wake_ctx(
        ThreadOrigin::User,
        thread_id.clone(),
        history_with_proposal(&thread_id, &first[0]),
    );
    assert!(
        hook.special_proposals(&advanced, SpecialBoundary::WakeSync)
            .is_empty(),
        "existing MemoryChange interval must not append a duplicate block"
    );
    // A stale interval ending before the current revision still advances from
    // its to_revision without repeating already covered revisions.
    if current >= 2 {
        let stale = SpecialPayload::MemoryChange(agos_domain::MemoryChangeBlock {
            from_revision: 0,
            to_revision: current - 1,
            tier: agos_domain::MemoryChangeTier::Details,
            changes: Vec::new(),
            pages: Vec::new(),
            summary: None,
        })
        .sanitize_markers();
        let proposal = SpecialBlockProposal::new(
            agos_domain::MessageSource::Memory,
            agos_domain::Provenance::Memory,
            stale,
        );
        let next = setup.wake_ctx(
            ThreadOrigin::User,
            thread_id.clone(),
            history_with_proposal(&thread_id, &proposal),
        );
        let proposals = hook.special_proposals(&next, SpecialBoundary::WakeSync);
        assert_eq!(proposals.len(), 1);
        let SpecialPayload::MemoryChange(block) = &proposals[0].payload else {
            panic!("expected MemoryChange payload");
        };
        assert_eq!(block.from_revision, current - 1);
        assert_eq!(block.to_revision, current);
    }
}
