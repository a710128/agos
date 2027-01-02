#![allow(missing_docs)]
mod support;

use agos_domain::*;
use agos_kernel::*;
use agos_model::*;
use agos_plugin::*;
use agos_runtime_host::ManualClock;
use agos_thread::*;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use support::*;

type GatePair = (Arc<(Mutex<bool>, Condvar)>, Arc<(Mutex<bool>, Condvar)>);
type ActionResults = Vec<(String, String)>;
type LifecycleActionResults = Vec<(String, ActionResults)>;

#[derive(Clone)]
struct ClarityState {
    manifest: PluginManifest,
    logs: Arc<Mutex<Vec<String>>>,
    host: Arc<Mutex<Option<Arc<dyn PluginHost>>>>,
    seen: Arc<Mutex<Vec<(String, ThreadId)>>>,
    converge: Arc<Mutex<Vec<ThreadId>>>,
    gate: Option<(ThreadLifecycleEvent, GatePair)>,
    fail_lifecycle: Option<ThreadLifecycleEvent>,
    lifecycle_checks: Arc<Mutex<Vec<ThreadLifecycleEvent>>>,
    lifecycle_action_results: Arc<Mutex<LifecycleActionResults>>,
    hook_actions_stage: Option<ThreadHookStage>,
    hook_action_results: Arc<Mutex<ActionResults>>,
    fail_startup: bool,
    spawn_on_startup: bool,
    spawned: Arc<Mutex<Vec<ThreadId>>>,
    timer_fired: Arc<AtomicBool>,
    is_barrier: bool,
    barrier_fired: Arc<AtomicBool>,
    delete_gate: Option<GatePair>,
}

impl ClarityState {
    fn new(id: &str) -> Self {
        Self {
            manifest: PluginManifest::new(
                PluginId::new(id).unwrap(),
                PluginVersion::new(1, 0, 0),
                BTreeSet::from([
                    Capability::SpecialBlocks,
                    Capability::ThreadHooks,
                    Capability::InternalTasks,
                    Capability::BackgroundWork,
                    Capability::BotData,
                    Capability::PreResponseGate,
                ]),
                BTreeSet::new(),
            ),
            logs: Arc::new(Mutex::new(Vec::new())),
            host: Arc::new(Mutex::new(None)),
            seen: Arc::new(Mutex::new(Vec::new())),
            converge: Arc::new(Mutex::new(Vec::new())),
            gate: None,
            fail_lifecycle: None,
            lifecycle_checks: Arc::new(Mutex::new(Vec::new())),
            lifecycle_action_results: Arc::new(Mutex::new(Vec::new())),
            hook_actions_stage: None,
            hook_action_results: Arc::new(Mutex::new(Vec::new())),
            fail_startup: false,
            spawn_on_startup: false,
            spawned: Arc::new(Mutex::new(Vec::new())),
            timer_fired: Arc::new(AtomicBool::new(false)),
            is_barrier: false,
            barrier_fired: Arc::new(AtomicBool::new(false)),
            delete_gate: None,
        }
    }

    fn log(&self, entry: impl Into<String>) {
        self.logs.lock().unwrap().push(entry.into());
    }

    fn spawned_threads(&self) -> Vec<ThreadId> {
        self.spawned.lock().unwrap().clone()
    }

    fn last_seen(&self, event: &str) -> Option<ThreadId> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(name, _)| name == event)
            .map(|(_, id)| id.clone())
    }
}

struct ClarityFactory {
    state: ClarityState,
}

impl PluginFactory for ClarityFactory {
    fn manifest(&self) -> PluginManifest {
        self.state.manifest.clone()
    }
    fn validate_config(&self, config: &JsonValue) -> Result<(), PluginError> {
        agos_domain::validate_plugin_config(config).map_err(PluginError::invalid_config)
    }
    fn open(&self, ctx: PluginOpenCtx) -> Result<Arc<dyn BotPlugin>, PluginOpenError> {
        *self.state.host.lock().unwrap() = Some(Arc::clone(&ctx.host));
        Ok(Arc::new(ClarityPlugin {
            state: self.state.clone(),
        }))
    }
}

fn host_error_label<T>(result: Result<T, HostError>) -> String {
    match result {
        Ok(_) => "ok".to_owned(),
        Err(HostError::Conflict(_)) => "conflict".to_owned(),
        Err(HostError::NotFound) => "not_found".to_owned(),
        Err(HostError::Reentrant) => "reentrant".to_owned(),
        Err(HostError::Invalid(_)) => "invalid".to_owned(),
        Err(HostError::Internal(message)) => format!("internal:{message}"),
    }
}

fn attempt_host_actions(
    host: &dyn PluginHost,
    bot_id: &BotId,
    thread_id: &ThreadId,
    now: Timestamp,
) -> Vec<(String, String)> {
    let make_spec = || TaskSpec {
        bot_id: bot_id.clone(),
        title: "phase-spawn".to_owned(),
        origin: TaskOrigin::Fresh,
        options: ForkOptions {
            durability: agos_thread::Durability::Ephemeral,
            ownership: Ownership::BotRootDetached,
            ..ForkOptions::default()
        },
    };
    let point = ForkPoint {
        source: thread_id.clone(),
        bot: bot_id.clone(),
        head: None,
        open_tools: Vec::new(),
        open_turns: Vec::new(),
        active_jobs: Vec::new(),
        source_base_priority: 128,
        bot_base_priority: 128,
        core_ledger: Vec::new(),
        core_state: CoreThreadState::default(),
    };
    let wake_item = InboxItem::new(
        host.ids().next_message_id(),
        ItemType::User,
        Delivery::Queue,
        false,
        MessageSource::User,
        vec![ContentBlock::text("phase wake", Provenance::User)],
        "phase-wake",
        now,
    );
    vec![
        (
            "register_thread_hooks".to_owned(),
            host_error_label(host.register_thread_hooks(
                thread_id,
                ThreadHookMask::from_stage(ThreadHookStage::TurnSettled),
            )),
        ),
        (
            "unregister_thread_hooks".to_owned(),
            host_error_label(host.unregister_thread_hooks(
                thread_id,
                ThreadHookMask::from_stage(ThreadHookStage::TurnSettled),
            )),
        ),
        (
            "enqueue_plugin_block".to_owned(),
            host_error_label(host.enqueue_plugin_block(
                thread_id,
                PluginBlockDraft::new("phase.notice", "phase body"),
                EnqueueOptions::default(),
            )),
        ),
        (
            "spawn_task_thread".to_owned(),
            host_error_label(host.spawn_task_thread(make_spec())),
        ),
        (
            "capture_fork_point".to_owned(),
            host_error_label(host.capture_fork_point(thread_id)),
        ),
        (
            "spawn_task_thread_at".to_owned(),
            host_error_label(host.spawn_task_thread_at(point, make_spec())),
        ),
        (
            "wake_thread".to_owned(),
            host_error_label(host.wake_thread(thread_id, WakeInput::new(wake_item))),
        ),
        (
            "interrupt_thread".to_owned(),
            host_error_label(host.interrupt_thread(thread_id)),
        ),
        (
            "retire_thread".to_owned(),
            host_error_label(host.retire_thread(thread_id)),
        ),
        (
            "complete_turn_gate".to_owned(),
            host_error_label(host.complete_turn_gate(
                thread_id,
                &GateId::parse("gat_018f0000-0000-7000-8000-000000000001").unwrap(),
                GateOutcome::Ready,
            )),
        ),
        (
            "schedule_callback".to_owned(),
            host_error_label(host.schedule_callback(
                Timestamp::from_unix_millis(now.as_unix_millis().saturating_add(1000)),
                Box::new(|| {}),
            )),
        ),
        (
            "spawn_blocking".to_owned(),
            match host.spawn_blocking(Box::new(|| {})) {
                Ok(()) => "ok".to_owned(),
                Err(SpawnError::Rejected(message))
                    if message.contains("committed") || message.contains("deleted") =>
                {
                    "conflict".to_owned()
                }
                Err(other) => format!("rejected:{other}"),
            },
        ),
        (
            "cancel_callback".to_owned(),
            if host.cancel_callback(TimerKey::new(0)) {
                "true".to_owned()
            } else {
                "false".to_owned()
            },
        ),
    ]
}

struct ClarityPlugin {
    state: ClarityState,
}

impl BotPlugin for ClarityPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.state.manifest
    }
    fn on_thread_lifecycle(
        &self,
        ctx: &ThreadLifecycleCtx,
        reg: &mut dyn ThreadHookRegistrar,
    ) -> Result<(), PluginError> {
        self.state
            .log(format!("lifecycle:{}:{}", ctx.event, ctx.thread.thread_id));
        self.state
            .seen
            .lock()
            .unwrap()
            .push((ctx.event.as_str().to_owned(), ctx.thread.thread_id.clone()));
        if let Some((event, gate)) = &self.state.gate
            && *event == ctx.event
        {
            {
                let (lock, cv) = &*gate.0;
                let mut entered = lock.lock().unwrap();
                *entered = true;
                cv.notify_all();
            }
            {
                let (lock, cv) = &*gate.1;
                let mut released = lock.lock().unwrap();
                while !*released {
                    released = cv.wait(released).unwrap_or_else(|e| e.into_inner());
                }
            }
        }
        if self
            .state
            .lifecycle_checks
            .lock()
            .unwrap()
            .contains(&ctx.event)
        {
            let results = attempt_host_actions(
                ctx.host.as_ref(),
                &ctx.thread.bot_id,
                &ctx.thread.thread_id,
                ctx.now,
            );
            self.state
                .lifecycle_action_results
                .lock()
                .unwrap()
                .push((ctx.event.as_str().to_owned(), results));
        }
        if self.state.fail_lifecycle == Some(ctx.event) {
            return Err(PluginError::new(
                PluginErrorKind::LifecycleFailed,
                "planned lifecycle failure",
            ));
        }
        reg.register(ThreadHookMask::from_stages([
            ThreadHookStage::ThreadInit,
            ThreadHookStage::WakeSync,
            ThreadHookStage::PreResponseGate,
            ThreadHookStage::ForkInit,
            ThreadHookStage::RestartRecovery,
            ThreadHookStage::FirstModelRequest,
            ThreadHookStage::TurnSettled,
            ThreadHookStage::ThreadClosed,
            ThreadHookStage::InboxDelivered,
        ]))
    }
    fn on_thread_hook(&self, ctx: &ThreadHookCtx<'_>) -> HookOutcome {
        self.state.log(format!(
            "hook:{}:{}",
            ctx.stage.as_str(),
            ctx.thread.thread_id
        ));
        if self.state.hook_actions_stage == Some(ctx.stage) {
            let results =
                attempt_host_actions(ctx.host, &ctx.thread.bot_id, &ctx.thread.thread_id, ctx.now);
            self.state
                .hook_action_results
                .lock()
                .unwrap()
                .extend(results);
        }
        match ctx.stage {
            ThreadHookStage::PreResponseGate => HookOutcome::Gate(PluginGateDecision::Proceed),
            ThreadHookStage::TurnSettled
            | ThreadHookStage::ThreadClosed
            | ThreadHookStage::InboxDelivered => HookOutcome::Observed,
            ThreadHookStage::ForkInit => HookOutcome::Fork(ForkInitResult {
                blocks: Vec::new(),
                core_blocks: Vec::new(),
            }),
            _ => HookOutcome::Empty,
        }
    }
    fn startup(&self, ctx: &BotStartupCtx) -> Result<(), PluginError> {
        self.state.log("startup");
        if self.state.spawn_on_startup {
            let thread_id = ctx
                .host
                .spawn_task_thread(TaskSpec {
                    bot_id: ctx.bot_id.clone(),
                    title: "rollback-owned".to_owned(),
                    origin: TaskOrigin::Fresh,
                    options: ForkOptions {
                        durability: agos_thread::Durability::Ephemeral,
                        ownership: Ownership::BotRootDetached,
                        ..ForkOptions::default()
                    },
                })
                .map_err(|error| {
                    PluginError::new(PluginErrorKind::LifecycleFailed, error.to_string())
                })?;
            self.state.spawned.lock().unwrap().push(thread_id);
            let fired = Arc::clone(&self.state.timer_fired);
            ctx.host
                .schedule_callback(
                    Timestamp::from_unix_millis(ctx.now.as_unix_millis().saturating_add(1000)),
                    Box::new(move || fired.store(true, Ordering::SeqCst)),
                )
                .map_err(|error| {
                    PluginError::new(PluginErrorKind::LifecycleFailed, error.to_string())
                })?;
        }
        if self.state.is_barrier {
            let fired = Arc::clone(&self.state.barrier_fired);
            ctx.host
                .schedule_callback(
                    Timestamp::from_unix_millis(ctx.now.as_unix_millis().saturating_add(200)),
                    Box::new(move || fired.store(true, Ordering::SeqCst)),
                )
                .map_err(|error| {
                    PluginError::new(PluginErrorKind::LifecycleFailed, error.to_string())
                })?;
        }
        if self.state.fail_startup {
            return Err(PluginError::new(
                PluginErrorKind::LifecycleFailed,
                "planned startup failure",
            ));
        }
        Ok(())
    }
    fn on_bot_deleted(&self, ctx: &BotDeleteCtx) {
        self.state.log(format!("on_bot_deleted:{}", ctx.bot_id));
        if let Some((entered, release)) = &self.state.delete_gate {
            {
                let (lock, cv) = &**entered;
                let mut flag = lock.lock().unwrap();
                *flag = true;
                cv.notify_all();
            }
            {
                let (lock, cv) = &**release;
                let mut flag = lock.lock().unwrap();
                while !*flag {
                    flag = cv.wait(flag).unwrap_or_else(|e| e.into_inner());
                }
            }
        }
    }
    fn shutdown(&self, ctx: &ShutdownCtx) -> Result<(), PluginError> {
        self.state.log(format!("shutdown:{}", ctx.reason.as_str()));
        Ok(())
    }
    fn cancel_thread_work(
        &self,
        thread_id: &ThreadId,
        reason: &str,
        _wake: bool,
    ) -> Vec<ToolCallId> {
        self.state.log(format!("cancel_work:{thread_id}:{reason}"));
        Vec::new()
    }
    fn converge_closed_threads(&self, closed: &[ThreadId]) -> Result<(), PluginError> {
        for thread_id in closed {
            self.state.log(format!("converge:{thread_id}"));
            self.state.converge.lock().unwrap().push(thread_id.clone());
        }
        Ok(())
    }
}

fn registration(id: &str) -> BotPluginRegistration {
    BotPluginRegistration::new(
        PluginId::new(id).unwrap(),
        PluginVersion::new(1, 0, 0),
        JsonValue::Object(Default::default()),
    )
}

fn assemble(
    db: &TempDb,
    driver: Arc<dyn ModelDriver>,
    clock: &Arc<ManualClock>,
    ids: &Arc<DeterministicIdGenerator>,
    factories: Vec<Arc<dyn PluginFactory>>,
    defaults: Vec<BotPluginRegistration>,
) -> Kernel {
    let ports = new_ports(&db.path, driver, clock, ids, RuntimeHostConfig::default())
        .with_plugin_data_root(db.dir.clone())
        .with_default_plugins(defaults);
    let registry = PluginRegistry::try_from_factories(factories).expect("registry");
    Kernel::assemble(ports, registry).expect("assemble")
}

fn assert_rejected_actions(results: &[(String, String)]) {
    assert!(!results.is_empty(), "expected host action results");
    for (name, result) in results {
        if name == "cancel_callback" {
            assert_eq!(result, "false", "action {name}");
        } else {
            assert_eq!(result, "conflict", "action {name}");
        }
    }
}

#[test]
fn inv_plg_2_plg_5_phase_guards_reject_mutating_host_actions_in_lifecycle_stages() {
    // INV-PLG-2 / INV-PLG-5: Attached/Creating/Forking lifecycle callbacks run
    // with a Lifecycle-scoped host that rejects every mutating host action with
    // Conflict; a committed instance can still capture fork points.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let state = ClarityState::new("phase");
    *state.lifecycle_checks.lock().unwrap() = vec![
        ThreadLifecycleEvent::Attached,
        ThreadLifecycleEvent::Creating,
        ThreadLifecycleEvent::Forking,
    ];
    let factory = Arc::new(ClarityFactory {
        state: state.clone(),
    });
    let kernel = assemble(
        &db,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![factory],
        Vec::new(),
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let main = kernel
        .create_thread(&bot_id, Some("main".to_owned()), None)
        .unwrap();
    kernel
        .register_bot_plugin(&bot_id, registration("phase"))
        .unwrap();
    let second = kernel
        .create_thread(&bot_id, Some("second".to_owned()), None)
        .unwrap();
    let fork = kernel
        .fork_thread(main.clone(), ForkOptions::default())
        .unwrap();
    let results = state.lifecycle_action_results.lock().unwrap().clone();
    let events: Vec<&str> = results.iter().map(|(event, _)| event.as_str()).collect();
    assert!(events.contains(&"attached"), "results: {results:?}");
    assert!(events.contains(&"creating"), "results: {results:?}");
    assert!(events.contains(&"forking"), "results: {results:?}");
    for (event, actions) in &results {
        assert_rejected_actions(actions);
        assert!(
            actions.iter().all(|(name, result)| {
                if name == "cancel_callback" {
                    result == "false"
                } else {
                    result == "conflict"
                }
            }),
            "event {event} actions: {actions:?}"
        );
    }
    // Only the committed plugin host can capture fork points.
    let host = state.host.lock().unwrap().clone().expect("host");
    let point = host.capture_fork_point(&main).expect("committed capture");
    assert_eq!(point.source, main);
    assert_eq!(point.bot, bot_id);
    assert!(
        kernel.plugin_thread_hook_mask_bits(&bot_id, &main, &PluginId::new("phase").unwrap()) != 0
    );
    assert!(kernel.get_thread(&second).is_ok());
    assert!(kernel.get_thread(&fork).is_ok());
    // No side effects leaked from rejected lifecycle host actions.
    assert!(state.spawned_threads().is_empty());
    kernel.shutdown().unwrap();
}

#[test]
fn inv_plg_2_plg_5_startup_rollback_deactivates_host_before_cleanup_and_blocks_hook_actions() {
    // INV-PLG-2 / INV-PLG-5 / INV-KER-2: startup failure deactivates the plugin
    // phase before cleanup; ThreadClosed reached while cancelling owned work
    // cannot enqueue/spawn/wake/schedule callbacks, and no owned task/timer/mask
    // or block remains. A barrier plugin proves the cancelled timer never fires.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let barrier_state = ClarityState::new("barrier");
    let mut barrier_state = barrier_state;
    barrier_state.is_barrier = true;
    let mut state = ClarityState::new("rollback");
    state.fail_startup = true;
    state.spawn_on_startup = true;
    state.hook_actions_stage = Some(ThreadHookStage::ThreadClosed);
    let kernel = assemble(
        &db,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![
            Arc::new(ClarityFactory {
                state: barrier_state.clone(),
            }),
            Arc::new(ClarityFactory {
                state: state.clone(),
            }),
        ],
        vec![registration("barrier")],
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let main = kernel
        .create_thread(&bot_id, Some("main".to_owned()), None)
        .unwrap();
    assert!(
        kernel
            .register_bot_plugin(&bot_id, registration("rollback"))
            .is_err()
    );
    let spawned = state.spawned_threads();
    assert_eq!(spawned.len(), 1);
    assert!(
        kernel.get_thread(&spawned[0]).is_err(),
        "owned task must be cleaned up"
    );
    assert_eq!(
        kernel.plugin_thread_hook_mask_bits(&bot_id, &main, &PluginId::new("rollback").unwrap()),
        0
    );
    assert_eq!(
        kernel.plugin_thread_hook_mask_bits(
            &bot_id,
            &spawned[0],
            &PluginId::new("rollback").unwrap()
        ),
        0
    );
    assert!(
        state
            .logs
            .lock()
            .unwrap()
            .iter()
            .any(|entry| entry == "shutdown:plugin_unregistered")
    );
    let hook_results = state.hook_action_results.lock().unwrap().clone();
    assert!(
        hook_results
            .iter()
            .any(|(name, _)| name == "enqueue_plugin_block")
    );
    assert!(
        hook_results
            .iter()
            .any(|(name, _)| name == "spawn_task_thread")
    );
    assert!(hook_results.iter().any(|(name, _)| name == "wake_thread"));
    assert!(
        hook_results
            .iter()
            .any(|(name, _)| name == "schedule_callback")
    );
    assert!(
        hook_results
            .iter()
            .any(|(name, _)| name == "spawn_blocking")
    );
    assert_rejected_actions(&hook_results);
    // Advance clock: barrier callback proves the timer service processed due
    // timers, while the cancelled rollback timer never fires.
    clock.advance_ms(5_000);
    kernel.notify_clock_changed();
    assert!(wait_until(Duration::from_secs(5), || {
        barrier_state.barrier_fired.load(Ordering::SeqCst)
    }));
    assert!(!state.timer_fired.load(Ordering::SeqCst));
    let history = kernel
        .thread_history(&bot_id, &main, HistoryQuery::default())
        .unwrap();
    assert!(history.page.messages.iter().all(|message| {
        message
            .content
            .iter()
            .all(|block| !matches!(block, ContentBlock::Special(_)))
    }));
    kernel.shutdown().unwrap();
}

#[test]
fn inv_plg_2_plg_5_create_bot_startup_rollback_cleans_owned_task_and_blocks_hook_actions() {
    // INV-PLG-2 / INV-KER-2: rollback_created_bot deactivates the phase before
    // cleanup and leaves no bot, owned task, mask, or plugin block behind.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let mut state = ClarityState::new("rollback");
    state.fail_startup = true;
    state.spawn_on_startup = true;
    state.hook_actions_stage = Some(ThreadHookStage::ThreadClosed);
    let kernel = assemble(
        &db,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![Arc::new(ClarityFactory {
            state: state.clone(),
        })],
        vec![registration("rollback")],
    );
    assert!(kernel.create_bot(None, None).is_err());
    assert!(kernel.list_bots().unwrap().is_empty());
    let spawned = state.spawned_threads();
    assert_eq!(spawned.len(), 1);
    assert!(kernel.get_thread(&spawned[0]).is_err());
    let results = state.hook_action_results.lock().unwrap().clone();
    assert_rejected_actions(&results);
    kernel.shutdown().unwrap();
}

#[test]
fn inv_plg_2_plg_5_generation_change_rejects_thread_creation_and_rolls_back_masks() {
    // INV-PLG-2 / INV-KER-2: a root created while another plugin registers
    // changes the generation; final admission fails and masks/converge/dir are
    // rolled back with no residual thread.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let gate: GatePair = (
        Arc::new((Mutex::new(false), Condvar::new())),
        Arc::new((Mutex::new(false), Condvar::new())),
    );
    let mut blocker = ClarityState::new("blocker");
    blocker.gate = Some((ThreadLifecycleEvent::Creating, gate.clone()));
    let late = ClarityState::new("late");
    let kernel = Arc::new(assemble(
        &db,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![
            Arc::new(ClarityFactory {
                state: blocker.clone(),
            }),
            Arc::new(ClarityFactory {
                state: late.clone(),
            }),
        ],
        Vec::new(),
    ));
    let bot_id = kernel.create_bot(None, None).unwrap();
    let main = kernel
        .create_thread(&bot_id, Some("main".to_owned()), None)
        .unwrap();
    kernel
        .register_bot_plugin(&bot_id, registration("blocker"))
        .unwrap();
    let k_create = Arc::clone(&kernel);
    let bot_create = bot_id.clone();
    let create = std::thread::spawn(move || {
        k_create.create_thread(&bot_create, Some("second".to_owned()), None)
    });
    {
        let (lock, cv) = &*gate.0;
        let mut entered = lock.lock().unwrap();
        while !*entered {
            entered = cv.wait(entered).unwrap_or_else(|e| e.into_inner());
        }
    }
    let new_thread = blocker.last_seen("creating").expect("created thread id");
    assert_ne!(new_thread, main);
    kernel
        .register_bot_plugin(&bot_id, registration("late"))
        .unwrap();
    {
        let (lock, cv) = &*gate.1;
        let mut released = lock.lock().unwrap();
        *released = true;
        cv.notify_all();
    }
    let result = create.join().unwrap();
    assert!(
        matches!(result, Err(KernelError::Conflict(_))),
        "{result:?}"
    );
    assert!(
        kernel.get_thread(&new_thread).is_err(),
        "directory entry must be rolled back"
    );
    assert_eq!(
        kernel.plugin_thread_hook_mask_bits(
            &bot_id,
            &new_thread,
            &PluginId::new("blocker").unwrap()
        ),
        0
    );
    assert_eq!(
        kernel.plugin_thread_hook_mask_bits(&bot_id, &new_thread, &PluginId::new("late").unwrap()),
        0
    );
    assert!(blocker.converge.lock().unwrap().contains(&new_thread));
    assert!(late.converge.lock().unwrap().contains(&new_thread));
    assert!(kernel.get_thread(&main).is_ok());
    kernel.shutdown().unwrap();
}

#[test]
fn inv_plg_2_plg_5_delete_during_creation_rejects_thread_and_leaves_no_mask_or_directory() {
    // INV-PLG-2 / INV-KER-2: deletion during lifecycle construction rejects the
    // final admission and cleans masks/registry/directory.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let gate: GatePair = (
        Arc::new((Mutex::new(false), Condvar::new())),
        Arc::new((Mutex::new(false), Condvar::new())),
    );
    let mut blocker = ClarityState::new("blocker");
    blocker.gate = Some((ThreadLifecycleEvent::Creating, gate.clone()));
    let kernel = Arc::new(assemble(
        &db,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![Arc::new(ClarityFactory {
            state: blocker.clone(),
        })],
        Vec::new(),
    ));
    let bot_id = kernel.create_bot(None, None).unwrap();
    let _main = kernel
        .create_thread(&bot_id, Some("main".to_owned()), None)
        .unwrap();
    kernel
        .register_bot_plugin(&bot_id, registration("blocker"))
        .unwrap();
    let k_create = Arc::clone(&kernel);
    let bot_create = bot_id.clone();
    let create = std::thread::spawn(move || {
        k_create.create_thread(&bot_create, Some("second".to_owned()), None)
    });
    {
        let (lock, cv) = &*gate.0;
        let mut entered = lock.lock().unwrap();
        while !*entered {
            entered = cv.wait(entered).unwrap_or_else(|e| e.into_inner());
        }
    }
    let new_thread = blocker.last_seen("creating").expect("created thread id");
    let k_delete = Arc::clone(&kernel);
    let bot_delete = bot_id.clone();
    let delete =
        std::thread::spawn(move || k_delete.delete_bot(&bot_delete, Some("bye".to_owned())));
    // delete_bot can finish while construction is paused in the lifecycle hook
    // (main thread is idle and cascades without touching the creating caller).
    delete.join().unwrap().unwrap();
    {
        let (lock, cv) = &*gate.1;
        let mut released = lock.lock().unwrap();
        *released = true;
        cv.notify_all();
    }
    let result = create.join().unwrap();
    assert!(result.is_err(), "creation after deletion must fail");
    assert!(kernel.get_thread(&new_thread).is_err());
    assert_eq!(
        kernel.plugin_thread_hook_mask_bits(
            &bot_id,
            &new_thread,
            &PluginId::new("blocker").unwrap()
        ),
        0
    );
    kernel.shutdown().unwrap();
}

#[test]
fn inv_plg_2_plg_5_lifecycle_failure_rolls_back_partial_lifecycle_masks_and_directory() {
    // INV-PLG-2 / INV-KER-2: when one plugin's Creating/Forking lifecycle fails
    // after earlier plugins succeeded, masks/directory/registry are rolled back
    // and plugins are asked to converge the failed thread id.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let good = ClarityState::new("good");
    let mut bad = ClarityState::new("bad");
    bad.fail_lifecycle = Some(ThreadLifecycleEvent::Creating);
    let kernel = assemble(
        &db,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![
            Arc::new(ClarityFactory {
                state: good.clone(),
            }),
            Arc::new(ClarityFactory { state: bad.clone() }),
        ],
        vec![registration("good"), registration("bad")],
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    assert!(
        kernel
            .create_thread(&bot_id, Some("main".to_owned()), None)
            .is_err()
    );
    let failed_thread = good.last_seen("creating").expect("creating saw id");
    assert!(kernel.get_thread(&failed_thread).is_err());
    assert!(good.converge.lock().unwrap().contains(&failed_thread));
    assert_eq!(
        kernel.plugin_thread_hook_mask_bits(
            &bot_id,
            &failed_thread,
            &PluginId::new("good").unwrap()
        ),
        0
    );
    assert_eq!(
        kernel.plugin_thread_hook_mask_bits(
            &bot_id,
            &failed_thread,
            &PluginId::new("bad").unwrap()
        ),
        0
    );

    // Forking failure rolls back the fork id similarly (main thread creation
    // succeeds after switching the failure to Forking).
    bad.fail_lifecycle = None;
    let db2 = TempDb::new();
    let good2 = ClarityState::new("good");
    let mut bad2 = ClarityState::new("bad");
    bad2.fail_lifecycle = Some(ThreadLifecycleEvent::Forking);
    let kernel2 = assemble(
        &db2,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![
            Arc::new(ClarityFactory {
                state: good2.clone(),
            }),
            Arc::new(ClarityFactory {
                state: bad2.clone(),
            }),
        ],
        vec![registration("good"), registration("bad")],
    );
    let bot2 = kernel2.create_bot(None, None).unwrap();
    let main2 = kernel2
        .create_thread(&bot2, Some("main".to_owned()), None)
        .unwrap();
    assert!(
        kernel2
            .fork_thread(main2.clone(), ForkOptions::default())
            .is_err()
    );
    let failed_fork = good2.last_seen("forking").expect("forking saw id");
    assert!(kernel2.get_thread(&failed_fork).is_err());
    assert!(good2.converge.lock().unwrap().contains(&failed_fork));
    assert_eq!(
        kernel2.plugin_thread_hook_mask_bits(&bot2, &failed_fork, &PluginId::new("good").unwrap()),
        0
    );
    kernel.shutdown().unwrap();
    kernel2.shutdown().unwrap();
}

#[test]
fn inv_plg_2_inv_ker_2_concurrent_delete_waits_for_convergence() {
    // INV-PLG-2 / INV-KER-2: admin lock covers cascade/shutdown, so a second
    // concurrent delete waits and returns only after the first converged.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let entered = Arc::new((Mutex::new(false), Condvar::new()));
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let mut state = ClarityState::new("probe");
    state.delete_gate = Some((Arc::clone(&entered), Arc::clone(&release)));
    let kernel = Arc::new(assemble(
        &db,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![Arc::new(ClarityFactory {
            state: state.clone(),
        })],
        vec![registration("probe")],
    ));
    let bot_id = kernel.create_bot(None, None).unwrap();
    let _thread = kernel
        .create_thread(&bot_id, Some("main".to_owned()), None)
        .unwrap();
    let k1 = Arc::clone(&kernel);
    let b1 = bot_id.clone();
    let first = std::thread::spawn(move || k1.delete_bot(&b1, Some("first".to_owned())));
    {
        let (lock, cv) = &*entered;
        let mut flag = lock.lock().unwrap();
        while !*flag {
            flag = cv.wait(flag).unwrap_or_else(|e| e.into_inner());
        }
    }
    let (tx, rx) = std::sync::mpsc::channel();
    let k2 = Arc::clone(&kernel);
    let b2 = bot_id.clone();
    let second = std::thread::spawn(move || {
        let result = k2.delete_bot(&b2, Some("second".to_owned()));
        let _ = tx.send(result.is_ok());
    });
    assert!(
        rx.recv_timeout(Duration::from_millis(100)).is_err(),
        "second delete must wait for the in-flight delete to converge"
    );
    {
        let (lock, cv) = &*release;
        let mut flag = lock.lock().unwrap();
        *flag = true;
        cv.notify_all();
    }
    first.join().unwrap().unwrap();
    assert!(rx.recv_timeout(Duration::from_secs(5)).unwrap());
    second.join().unwrap();
    assert!(kernel.get_bot(&bot_id).unwrap().is_deleted());
    assert_eq!(
        state
            .logs
            .lock()
            .unwrap()
            .iter()
            .filter(|entry| entry.starts_with("on_bot_deleted:"))
            .count(),
        1
    );
    kernel.shutdown().unwrap();
}

#[test]
fn inv_plg_2_schedule_callback_removes_owned_timer_after_firing() {
    // INV-PLG-2: fired one-shot plugin callbacks are removed from owned_timers
    // so long-lived instances do not accumulate stale TimerKeys.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let state = ClarityState::new("timer");
    let kernel = assemble(
        &db,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![Arc::new(ClarityFactory {
            state: state.clone(),
        })],
        vec![registration("timer")],
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let host = state.host.lock().unwrap().clone().expect("host");
    let plugin_id = PluginId::new("timer").unwrap();
    let fired = Arc::new(AtomicBool::new(false));
    let fired_clone = Arc::clone(&fired);
    host.schedule_callback(
        Timestamp::from_unix_millis(START_MS + 500),
        Box::new(move || fired_clone.store(true, Ordering::SeqCst)),
    )
    .expect("schedule");
    assert_eq!(kernel.plugin_owned_timer_count(&bot_id, &plugin_id), 1);
    clock.advance_ms(1_000);
    kernel.notify_clock_changed();
    assert!(wait_until(Duration::from_secs(5), || {
        fired.load(Ordering::SeqCst)
    }));
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.plugin_owned_timer_count(&bot_id, &plugin_id) == 0
    }));
    kernel.shutdown().unwrap();
}
