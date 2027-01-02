//! Wake-sync hook tests for `MemoryChangeBlock` tiers, skip paths, and hook-state updates.
//!
//! Spec: docs/architecture/memory-store.md, docs/architecture/memory-retrieval.md
//! Invariants: INV-MEM-22, INV-MEM-23, INV-MEM-24.

use crate::memory::batch::{Batch, BatchActor, EntryDraft, MemoryOp};
use crate::memory::config::MemoryConfig;
use crate::memory::fs as memio;
use crate::memory::model::{EntryOrigin, PagePath};
use crate::memory::store::{BotStore, memory_root_for};
use crate::memory::subsystem::MemorySubsystem;
use agos_domain::{
    BotId, Delivery, DeterministicIdGenerator, EventEnvelope, EventPayload, HistoryQuery,
    HistorySegment, HistorySnapshot, HookStateEntry, HookStateScope, HookStateSnapshot,
    IdGenerator, ItemType, JsonValue, LogicalHistory, MessageId, MessageSource, Provenance,
    RestartNoticePayload, RootTurnKey, SpecialPayload, ThreadId, ThreadOrigin, Timestamp,
    TurnResumedPayload, TurnSettled,
};
use agos_model::{MockDriver, MockScript, ModelDriver, RESTART_NOTICE_MESSAGE};
use agos_thread::{
    BoxedTask, DeadlineToken, ExtError, ForkPoint, GateOutcome, HistorySource, HistorySourceError,
    HookHost, HostError, SpawnError, SpecialBlockProposal, SpecialBoundary, TaskSpec, TimerKey,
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
        _q: HistoryQuery,
    ) -> Result<HistorySnapshot, HostError> {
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

    fn wake_ctx(&self, origin: ThreadOrigin, last_revision: Option<u64>) -> agos_thread::WakeCtx {
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let thread_id = ids.next_thread_id();
        let trigger = ids.next_message_id();
        let mut hook_state = HookStateSnapshot::new();
        if let Some(value) = last_revision {
            hook_state.insert(
                HookStateScope::Thread,
                "memory.last_memory_revision".to_owned(),
                JsonValue::Integer(value as i64),
            );
        }
        agos_thread::WakeCtx {
            bot_id: self.bot_id.clone(),
            thread_id: thread_id.clone(),
            root: RootTurnKey {
                thread_id,
                trigger_message_id: trigger.clone(),
            },
            trigger_message_id: trigger,
            task_tag: None,
            task_context: agos_thread::TaskContext {
                bot_id: self.bot_id.clone(),
                thread_id: ids.next_thread_id(),
                origin,
                base_priority: 128,
                durability: agos_thread::Durability::Durable,
                ownership: agos_thread::Ownership::BotRootDetached,
                tool_policy: agos_thread::ToolPolicy::All,
                task_tag: None,
                budgets: agos_thread::TaskBudgets::default(),
            },
            history: LogicalHistory::from_head(None),
            delivered_message_ids: Vec::new(),
            hook_state,
        }
    }
}

struct AcceptAllResolver;
impl crate::memory::batch::EvidenceResolver for AcceptAllResolver {
    fn resolve(&self, _bot_id: &BotId, _evidence: &str) -> crate::memory::batch::EvidenceSource {
        crate::memory::batch::EvidenceSource::UserOrClient
    }
}

fn wake_proposals(
    setup: &Setup,
    origin: ThreadOrigin,
    last_revision: Option<u64>,
) -> Vec<SpecialBlockProposal> {
    let hook = setup.memory.context_hooks().remove(0);
    let ctx = setup.wake_ctx(origin, last_revision);
    hook.special_proposals(&ctx, SpecialBoundary::WakeSync)
}

fn state_value_u64(entry: &HookStateEntry) -> Option<u64> {
    match &entry.value {
        JsonValue::Integer(value) if *value >= 0 => Some(*value as u64),
        JsonValue::Unsigned(value) => Some(*value),
        _ => None,
    }
}

fn proposal_state_u64(proposal: &SpecialBlockProposal, key: &str) -> Option<u64> {
    proposal
        .state_updates
        .iter()
        .find(|entry| entry.key == key)
        .and_then(state_value_u64)
}

fn entries_state_u64(entries: &[HookStateEntry], key: &str) -> Option<u64> {
    entries
        .iter()
        .find(|entry| entry.key == key)
        .and_then(state_value_u64)
}

fn apply_state_entries(state: &HookStateSnapshot, entries: &[HookStateEntry]) -> HookStateSnapshot {
    let mut next = state.clone();
    for entry in entries {
        next.insert_entry(entry.clone());
    }
    next
}

#[test]
fn wake_sync_selects_details_files_invalidated_and_advances_hook_state_inv_mem_22() {
    // INV-MEM-22: three tiers are selected deterministically from config
    // thresholds; every tier still advances HookState.
    let details = Setup::new("wake-details", MemoryConfig::default(), 2, true);
    let proposals = wake_proposals(&details, ThreadOrigin::User, Some(0));
    assert_eq!(proposals.len(), 1);
    assert_eq!(
        proposal_state_u64(&proposals[0], "memory.last_memory_revision"),
        Some(1)
    );
    let SpecialPayload::MemoryChange(block) =
        proposals[0].payload.as_ref().expect("MemoryChange payload")
    else {
        panic!("expected MemoryChange payload");
    };
    assert_eq!(block.from_revision, 0);
    assert_eq!(block.to_revision, 1);
    assert_eq!(block.tier, agos_domain::MemoryChangeTier::Details);
    assert_eq!(block.changes.len(), 2);
    let debug = format!("{block:?}");
    assert!(!debug.contains("body secret sentinel"));
    assert!(!debug.contains(&details.home.path().to_string_lossy().into_owned()));

    let files_config = MemoryConfig {
        change_block_detail_max_entries: 1,
        ..MemoryConfig::default()
    };
    let files = Setup::new("wake-files", files_config, 2, true);
    let proposals = wake_proposals(&files, ThreadOrigin::User, Some(0));
    assert_eq!(proposals.len(), 1);
    assert_eq!(
        proposal_state_u64(&proposals[0], "memory.last_memory_revision"),
        Some(1)
    );
    let SpecialPayload::MemoryChange(block) =
        proposals[0].payload.as_ref().expect("MemoryChange payload")
    else {
        panic!("expected MemoryChange payload");
    };
    assert_eq!(block.tier, agos_domain::MemoryChangeTier::Files);
    assert_eq!(block.pages.len(), 2);
    assert!(block.changes.is_empty());
    assert!(block.pages.iter().all(|page| !page.summary.is_empty()));

    let invalid_config = MemoryConfig {
        change_block_detail_max_entries: 1,
        change_block_file_list_max_pages: 1,
        ..MemoryConfig::default()
    };
    let invalid = Setup::new("wake-invalid", invalid_config, 2, true);
    let proposals = wake_proposals(&invalid, ThreadOrigin::User, Some(0));
    assert_eq!(proposals.len(), 1);
    assert_eq!(
        proposal_state_u64(&proposals[0], "memory.last_memory_revision"),
        Some(1)
    );
    let SpecialPayload::MemoryChange(block) =
        proposals[0].payload.as_ref().expect("MemoryChange payload")
    else {
        panic!("expected MemoryChange payload");
    };
    assert_eq!(block.tier, agos_domain::MemoryChangeTier::Invalidated);
    assert!(block.changes.is_empty());
    assert!(block.pages.is_empty());
    assert!(block.summary.is_some());

    // No lag and empty store produce no block and no HookState update.
    assert!(wake_proposals(&details, ThreadOrigin::User, Some(1)).is_empty());
    let empty = Setup::new("wake-empty", MemoryConfig::default(), 0, true);
    assert!(wake_proposals(&empty, ThreadOrigin::User, Some(0)).is_empty());
}

#[test]
fn wake_sync_skips_automated_unavailable_and_read_only_inv_mem_22_23() {
    // INV-MEM-22 / INV-MEM-23: Automated threads never sync; unavailable and
    // read-only stores skip without advancing HookState and retry next wake.
    let setup = Setup::new("wake-skip", MemoryConfig::default(), 2, false);
    let hook = setup.memory.context_hooks().remove(0);
    let task_ctx = setup.wake_ctx(ThreadOrigin::User, Some(0)).task_context;
    // Store slot unavailable: no initial HookState and no wake-sync proposal.
    assert!(hook.initial_hook_state(&task_ctx).is_empty());
    let user_ctx = setup.wake_ctx(ThreadOrigin::User, Some(0));
    assert!(
        hook.special_proposals(&user_ctx, SpecialBoundary::WakeSync)
            .is_empty()
    );
    // Opening the bot later lets the next wake retry and produce the block.
    setup
        .memory
        .runtime()
        .bot_created(&setup.bot_id)
        .expect("open");
    let proposals = hook.special_proposals(&user_ctx, SpecialBoundary::WakeSync);
    assert_eq!(proposals.len(), 1);
    assert_eq!(
        proposal_state_u64(&proposals[0], "memory.last_memory_revision"),
        Some(1)
    );
    assert_eq!(
        entries_state_u64(
            &hook.initial_hook_state(&task_ctx),
            "memory.last_memory_revision"
        ),
        Some(1)
    );
    // Automated thread still gets initial HookState value but never wake sync.
    let automated_ctx = setup.wake_ctx(ThreadOrigin::Automated, Some(0));
    assert!(
        hook.special_proposals(&automated_ctx, SpecialBoundary::WakeSync)
            .is_empty()
    );

    // Read-only store (corrupt tx fail-closed) skips sync and does not advance.
    let read_only = Setup::new("wake-readonly", MemoryConfig::default(), 1, false);
    let root = memory_root_for(read_only.home.path(), &read_only.bot_id);
    memio::abs_write(&root.join(".tx/tx.json"), b"{not a tx");
    read_only
        .memory
        .runtime()
        .bot_created(&read_only.bot_id)
        .expect("open readonly");
    let hook = read_only.memory.context_hooks().remove(0);
    let ctx = read_only.wake_ctx(ThreadOrigin::User, Some(0));
    assert_eq!(
        entries_state_u64(
            &hook.initial_hook_state(&ctx.task_context),
            "memory.last_memory_revision"
        ),
        Some(1),
        "read-only store still exposes its persisted revision for initial hook state"
    );
    assert!(
        hook.special_proposals(&ctx, SpecialBoundary::WakeSync)
            .is_empty(),
        "read-only store must skip wake sync"
    );
    let _ = (
        &setup.host,
        MessageId::parse("msg_01800000-0000-7000-8000-000000000000").unwrap(),
        ItemType::Synthetic,
        Delivery::Steer,
        MessageSource::System,
        Provenance::System,
        ExtError::new("x"),
        GateOutcome::Cancelled,
        ForkPoint {
            source: setup.wake_ctx(ThreadOrigin::User, None).thread_id,
            bot: setup.bot_id.clone(),
            head: None,
            open_tools: Vec::new(),
            open_turns: Vec::new(),
            active_jobs: Vec::new(),
            source_base_priority: 128,
            bot_base_priority: 128,
            hook_state: Default::default(),
        },
        TimerKey::new(1),
    );
}

#[test]
fn inv_thr_10_inv_mem_22_memory_change_summary_with_marker_does_not_stall_wake_sync() {
    // INV-THR-10 / INV-MEM-22 / INV-MOD-6: a memory entry whose summary
    // contains the outer MemoryChange marker is sanitized, so wake sync emits
    // one valid MemoryChange block plus HookState update and never stalls.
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
    let proposals = wake_proposals(&setup, ThreadOrigin::User, Some(0));
    assert_eq!(proposals.len(), 1);
    assert_eq!(
        proposal_state_u64(&proposals[0], "memory.last_memory_revision"),
        Some(1)
    );
    let SpecialPayload::MemoryChange(block) =
        proposals[0].payload.as_ref().expect("MemoryChange payload")
    else {
        panic!("expected MemoryChange payload");
    };
    assert!(!block.changes.is_empty());
    if let Some(summary) = &block.summary {
        assert!(!summary.contains("<agos_memory_change>"));
    }
    assert!(
        block
            .changes
            .iter()
            .all(|change| !change.summary.contains("<agos_memory_change>"))
    );
    let block = agos_domain::SpecialBlock::new(
        proposals[0].payload.clone().expect("MemoryChange payload"),
        proposals[0].provenance.clone(),
    )
    .expect("proposal validates");
    let rendered = agos_model::render_special(&block).expect("renders");
    assert_eq!(rendered.matches("<agos_memory_change>").count(), 1);
}

#[test]
fn inv_mem_18_inv_mem_20_inv_thr_10_memory_context_marker_body_reused_across_roots_and_restart() {
    // INV-MEM-18 / INV-MEM-20 / INV-THR-10: memory content containing canonical
    // special markers is cleaned before snapshot/compare/render and stored in
    // hook state; the cleaned body/hash is reused across root turns and a
    // same-root restart (effective original trigger) appends no duplicate.
    let home = memio::TempHome::new("wake-context-marker-reuse");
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
    let base = setup.wake_ctx(ThreadOrigin::User, Some(1));
    let ctx_ids = DeterministicIdGenerator::new(1_700_000_000_100);
    let thread_id = ctx_ids.next_thread_id();
    let trigger1 = ctx_ids.next_message_id();
    let trigger2 = ctx_ids.next_message_id();
    let restart_trigger = ctx_ids.next_message_id();
    let task_context = base.task_context.clone();
    let make_ctx = |bot_id: &BotId,
                    trigger: MessageId,
                    history: LogicalHistory,
                    hook_state: HookStateSnapshot| agos_thread::WakeCtx {
        bot_id: bot_id.clone(),
        thread_id: thread_id.clone(),
        root: RootTurnKey {
            thread_id: thread_id.clone(),
            trigger_message_id: trigger.clone(),
        },
        trigger_message_id: trigger,
        task_tag: None,
        task_context: task_context.clone(),
        history,
        delivered_message_ids: Vec::new(),
        hook_state,
    };
    let empty_history = LogicalHistory::from_head(None);
    let proposals1 = hook.special_proposals(
        &make_ctx(
            &setup.bot_id,
            trigger1.clone(),
            empty_history.clone(),
            base.hook_state.clone(),
        ),
        SpecialBoundary::FirstModelRequest,
    );
    assert_eq!(proposals1.len(), 1);
    let proposal = &proposals1[0];
    let SpecialPayload::MemoryContext(payload) =
        proposal.payload.as_ref().expect("MemoryContext payload")
    else {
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
    let state_after_append = apply_state_entries(&base.hook_state, &proposal.state_updates);
    assert_eq!(
        state_after_append
            .root_value(&trigger1, "memory.context")
            .and_then(|value| match value {
                JsonValue::Object(map) => map.get("status"),
                _ => None,
            })
            .cloned(),
        Some(JsonValue::String("appended".to_owned()))
    );
    let thread_hash = state_after_append
        .thread_value("memory.last_context")
        .and_then(|value| match value {
            JsonValue::Object(map) => map.get("hash").cloned(),
            _ => None,
        });
    assert!(thread_hash.is_some());

    // Second root turn with unchanged memory reuses the cleaned hash state:
    // no MemoryContext block, only RootTurn reused state.
    let proposals2 = hook.special_proposals(
        &make_ctx(
            &setup.bot_id,
            trigger2,
            empty_history,
            state_after_append.clone(),
        ),
        SpecialBoundary::FirstModelRequest,
    );
    assert_eq!(proposals2.len(), 1);
    assert!(
        proposals2[0].payload.is_none(),
        "unchanged cleaned MemoryContext body must not append another block"
    );
    let reused_state = proposals2[0]
        .state_updates
        .iter()
        .find(|entry| entry.key == "memory.context")
        .expect("reused state entry");
    assert!(matches!(
        &reused_state.value,
        JsonValue::Object(map)
            if map.get("status") == Some(&JsonValue::String("reused".to_owned()))
    ));
    drop(hook);
    drop(setup.memory);

    // Mutate memory after the first root appended its block, then simulate a
    // same-root restart whose trigger is RestartNotice while TurnResumed points
    // at the original trigger: persisted RootTurn state on the effective
    // original trigger suppresses a duplicate block.
    let mut store2 = BotStore::open_with_config(
        setup.home.path(),
        &setup.bot_id,
        Arc::new(AcceptAllResolver),
        MemoryConfig::default(),
    )
    .expect("reopen store");
    store2
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("knowledge.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-02",
                    EntryOrigin::Collect,
                    vec![ctx_ids.next_message_id().to_string()],
                    "Added after crash",
                ),
            }]),
        )
        .expect("second commit");
    drop(store2);
    let memory2 = MemorySubsystem::new(
        MemoryConfig::default(),
        setup.home.path().to_path_buf(),
        Arc::clone(&setup.host) as Arc<dyn HookHost>,
        Arc::new(StubHistory),
    )
    .expect("restarted subsystem");
    memory2
        .runtime()
        .bot_created(&setup.bot_id)
        .expect("open bot2");
    let hook2 = memory2.context_hooks().remove(0);
    let restart_message = agos_domain::Message::from_parts(
        restart_trigger.clone(),
        thread_id.clone(),
        agos_domain::MessageSource::System,
        Some(ItemType::Synthetic),
        vec![agos_domain::ContentBlock::special(
            agos_domain::SpecialBlock::new(
                SpecialPayload::RestartNotice(RestartNoticePayload {
                    attempt: 1,
                    message: RESTART_NOTICE_MESSAGE.to_owned(),
                }),
                agos_domain::Provenance::System,
            )
            .expect("restart block"),
        )],
        true,
        "",
        None,
        Timestamp::from_unix_millis(1_700_000_000_300),
    );
    let restart_event = EventEnvelope::for_thread(
        setup.bot_id.clone(),
        thread_id.clone(),
        Timestamp::from_unix_millis(1_700_000_000_300),
        EventPayload::TurnResumed(TurnResumedPayload {
            trigger_message_id: trigger1.clone(),
            attempt: 1,
        }),
    );
    let restart_segment = HistorySegment::new(
        ctx_ids.next_segment_id(),
        thread_id.clone(),
        None,
        Arc::from([restart_event]),
        Arc::from([restart_message]),
    );
    let restart_history = LogicalHistory::from_head(Some(Arc::new(restart_segment)));
    let proposals_restart = hook2.special_proposals(
        &make_ctx(
            &setup.bot_id,
            restart_trigger,
            restart_history,
            state_after_append,
        ),
        SpecialBoundary::FirstModelRequest,
    );
    assert!(
        proposals_restart.is_empty(),
        "same root restart on effective original trigger must not append a duplicate MemoryContext block"
    );
}

#[test]
fn inv_mem_22_inv_thr_10_memory_change_existing_interval_skips_block_and_advances_state() {
    // INV-MEM-22 / INV-THR-10: the extension scans canonical MemoryChange
    // blocks from readonly history; an existing (from,to) interval suppresses
    // a duplicate block, and a lagging thread state only proposes advancing to
    // that block's to_revision. No metadata key is involved.
    let setup = Setup::new("wake-existing-change", MemoryConfig::default(), 2, true);
    let hook = setup.memory.context_hooks().remove(0);
    let ctx = setup.wake_ctx(ThreadOrigin::User, Some(0));
    let first = hook.special_proposals(&ctx, SpecialBoundary::WakeSync);
    assert_eq!(first.len(), 1);
    let SpecialPayload::MemoryChange(block) =
        first[0].payload.as_ref().expect("MemoryChange payload")
    else {
        panic!("expected MemoryChange");
    };
    assert_eq!((block.from_revision, block.to_revision), (0, 1));
    let canonical = agos_domain::SpecialBlock::new(
        first[0].payload.clone().expect("payload"),
        first[0].provenance.clone(),
    )
    .expect("canonical block");
    let ids = DeterministicIdGenerator::new(1_700_000_000_300);
    let message = agos_domain::Message::from_parts(
        ids.next_message_id(),
        ctx.thread_id.clone(),
        first[0].source.clone(),
        Some(ItemType::Synthetic),
        vec![agos_domain::ContentBlock::special(canonical)],
        false,
        "",
        None,
        Timestamp::from_unix_millis(1_700_000_000_200),
    );
    assert!(message.metadata.is_none());
    let head = Arc::new(agos_domain::HistorySegment::new(
        ids.next_segment_id(),
        ctx.thread_id.clone(),
        None,
        Arc::<[agos_domain::EventEnvelope]>::from([]),
        Arc::from([message]),
    ));
    let mut lagging = setup.wake_ctx(ThreadOrigin::User, Some(0));
    lagging.history = LogicalHistory::from_head(Some(head));
    let proposals = hook.special_proposals(&lagging, SpecialBoundary::WakeSync);
    assert_eq!(proposals.len(), 1);
    assert!(
        proposals[0].payload.is_none(),
        "existing MemoryChange interval must not append another block"
    );
    assert_eq!(
        proposal_state_u64(&proposals[0], "memory.last_memory_revision"),
        Some(1)
    );
    let caught_up = setup.wake_ctx(ThreadOrigin::User, Some(1));
    assert!(
        hook.special_proposals(&caught_up, SpecialBoundary::WakeSync)
            .is_empty()
    );
}
