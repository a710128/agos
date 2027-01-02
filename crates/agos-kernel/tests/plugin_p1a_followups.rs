#![allow(missing_docs)]
mod s5b1_common;
mod support;

use agos_domain::*;
use agos_kernel::*;
use agos_model::*;
use agos_plugin::*;
use agos_runtime_host::{HostClock, ManualClock};
use agos_storage::{Storage, StorageOptions};
use agos_thread::*;
use s5b1_common::{BlockGate, RoutingDriver, TestReply};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use support::*;

type SourceLog = (String, String, bool, bool);

#[derive(Clone)]
struct FollowState {
    manifest: PluginManifest,
    logs: Arc<Mutex<Vec<String>>>,
    sources: Arc<Mutex<Vec<SourceLog>>>,
    fail_lifecycle: Arc<Mutex<Option<ThreadLifecycleEvent>>>,
    panic_lifecycle: Arc<Mutex<Option<ThreadLifecycleEvent>>>,
    panic_hook: Arc<Mutex<Option<ThreadHookStage>>>,
    mismatch_hook: Arc<Mutex<Option<ThreadHookStage>>>,
    block_first: Arc<AtomicBool>,
    spawn_fail_startup: Arc<AtomicBool>,
    spawned: Arc<Mutex<Vec<ThreadId>>>,
    timer_fired: Arc<AtomicBool>,
    changing_sections: Arc<AtomicBool>,
    tool_enabled: Arc<AtomicBool>,
    sections_calls: Arc<AtomicUsize>,
    specs_calls: Arc<AtomicUsize>,
    tool_starts: Arc<AtomicUsize>,
    host: Arc<Mutex<Option<Arc<dyn PluginHost>>>>,
    panic_tool_source: Arc<AtomicBool>,
    precommit_guard: Arc<AtomicBool>,
    precommit_guard_results: Arc<Mutex<Vec<bool>>>,
}

impl FollowState {
    fn new(id: &str) -> Self {
        Self {
            manifest: PluginManifest::new(
                PluginId::new(id).unwrap(),
                PluginVersion::new(1, 0, 0),
                BTreeSet::from([
                    Capability::SystemPrompt,
                    Capability::ToolProvider,
                    Capability::SpecialBlocks,
                    Capability::ThreadHooks,
                    Capability::InternalTasks,
                    Capability::BackgroundWork,
                    Capability::BotData,
                    Capability::PreResponseGate,
                ]),
                BTreeSet::from([SpecialKind::ErrorContext]),
            ),
            logs: Arc::new(Mutex::new(Vec::new())),
            sources: Arc::new(Mutex::new(Vec::new())),
            fail_lifecycle: Arc::new(Mutex::new(None)),
            panic_lifecycle: Arc::new(Mutex::new(None)),
            panic_hook: Arc::new(Mutex::new(None)),
            mismatch_hook: Arc::new(Mutex::new(None)),
            block_first: Arc::new(AtomicBool::new(false)),
            spawn_fail_startup: Arc::new(AtomicBool::new(false)),
            spawned: Arc::new(Mutex::new(Vec::new())),
            timer_fired: Arc::new(AtomicBool::new(false)),
            changing_sections: Arc::new(AtomicBool::new(false)),
            tool_enabled: Arc::new(AtomicBool::new(false)),
            sections_calls: Arc::new(AtomicUsize::new(0)),
            specs_calls: Arc::new(AtomicUsize::new(0)),
            tool_starts: Arc::new(AtomicUsize::new(0)),
            host: Arc::new(Mutex::new(None)),
            panic_tool_source: Arc::new(AtomicBool::new(false)),
            precommit_guard: Arc::new(AtomicBool::new(false)),
            precommit_guard_results: Arc::new(Mutex::new(Vec::new())),
        }
    }
    fn log(&self, entry: impl Into<String>) {
        self.logs.lock().unwrap().push(entry.into());
    }
    fn logs_matching(&self, needle: &str) -> usize {
        self.logs
            .lock()
            .unwrap()
            .iter()
            .filter(|entry| entry.contains(needle))
            .count()
    }
}

struct FollowFactory {
    state: FollowState,
}

impl PluginFactory for FollowFactory {
    fn manifest(&self) -> PluginManifest {
        self.state.manifest.clone()
    }
    fn validate_config(&self, config: &JsonValue) -> Result<(), PluginError> {
        agos_domain::validate_plugin_config(config).map_err(PluginError::invalid_config)
    }
    fn open(&self, ctx: PluginOpenCtx) -> Result<Arc<dyn BotPlugin>, PluginOpenError> {
        self.state.log(format!("open:{}", ctx.mode.as_str()));
        *self.state.host.lock().unwrap() = Some(Arc::clone(&ctx.host));
        if self.state.precommit_guard.load(Ordering::SeqCst) {
            let dummy = ThreadId::parse("thr_018f0000-0000-7000-8000-000000000001")
                .expect("dummy thread id");
            let mut results = self.state.precommit_guard_results.lock().unwrap();
            results.push(
                ctx.host
                    .register_thread_hooks(&dummy, ThreadHookMask::default())
                    .is_err(),
            );
            let spec = TaskSpec {
                bot_id: ctx.bot_id.clone(),
                title: "precommit".to_owned(),
                origin: TaskOrigin::Fresh,
                options: ForkOptions {
                    origin: ThreadOrigin::Automated,
                    durability: agos_thread::Durability::Ephemeral,
                    ownership: Ownership::BotRootDetached,
                    priority: PriorityPolicy::EqualSource,
                    driver: None,
                    tool_policy: ToolPolicy::All,
                    task_tag: None,
                    budgets: TaskBudgets::default(),
                    hint: None,
                },
            };
            results.push(ctx.host.spawn_task_thread(spec).is_err());
            results.push(
                ctx.host
                    .schedule_callback(Timestamp::from_unix_millis(1), Box::new(|| {}))
                    .is_err(),
            );
        }
        Ok(Arc::new(FollowPlugin {
            state: self.state.clone(),
        }))
    }
}

struct FollowPlugin {
    state: FollowState,
}

fn error_context_proposal() -> CoreBlockProposal {
    CoreBlockProposal::new(
        MessageSource::System,
        Provenance::System,
        SpecialPayload::ErrorContext(ErrorContextPayload {
            agos_code: Some("probe".to_owned()),
            message: "probe block".to_owned(),
            retryable: false,
        }),
    )
}

impl BotPlugin for FollowPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.state.manifest
    }
    fn system_sections(&self) -> Vec<SystemSection> {
        let call = self.state.sections_calls.fetch_add(1, Ordering::SeqCst);
        let content = if self.state.changing_sections.load(Ordering::SeqCst) {
            format!("changing rule call {call}")
        } else {
            "static probe rule".to_owned()
        };
        vec![SystemSection::new(
            Provenance::System,
            format!("{}_section", self.state.manifest.id.as_str()),
            content,
        )]
    }
    fn tool_source(&self) -> Option<Arc<dyn ToolSource>> {
        if self.state.panic_tool_source.load(Ordering::SeqCst) {
            panic!("planned tool_source panic");
        }
        self.state.tool_enabled.load(Ordering::SeqCst).then(|| {
            Arc::new(FollowTool {
                state: self.state.clone(),
            }) as Arc<dyn ToolSource>
        })
    }
    fn on_thread_lifecycle(
        &self,
        ctx: &ThreadLifecycleCtx,
        reg: &mut dyn ThreadHookRegistrar,
    ) -> Result<(), PluginError> {
        self.state
            .log(format!("lifecycle:{}:{}", ctx.event, ctx.thread.thread_id));
        self.state.sources.lock().unwrap().push((
            ctx.event.as_str().to_owned(),
            ctx.thread.thread_id.as_str().to_owned(),
            ctx.source.is_some(),
            ctx.fork_point.is_some(),
        ));
        if *self.state.panic_lifecycle.lock().unwrap() == Some(ctx.event) {
            panic!("planned lifecycle panic");
        }
        if *self.state.fail_lifecycle.lock().unwrap() == Some(ctx.event) {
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
        if *self.state.panic_hook.lock().unwrap() == Some(ctx.stage) {
            panic!("planned hook panic");
        }
        if *self.state.mismatch_hook.lock().unwrap() == Some(ctx.stage) {
            return match ctx.stage {
                ThreadHookStage::FirstModelRequest => HookOutcome::Observed,
                ThreadHookStage::TurnSettled => HookOutcome::Propose(ProposalSet::default()),
                _ => HookOutcome::Empty,
            };
        }
        if ctx.stage == ThreadHookStage::FirstModelRequest
            && self.state.block_first.load(Ordering::SeqCst)
        {
            return HookOutcome::Propose(ProposalSet {
                blocks: Vec::new(),
                core_blocks: vec![error_context_proposal()],
            });
        }
        match ctx.stage {
            ThreadHookStage::ThreadInit
            | ThreadHookStage::WakeSync
            | ThreadHookStage::RestartRecovery
            | ThreadHookStage::FirstModelRequest => HookOutcome::Empty,
            ThreadHookStage::ForkInit => HookOutcome::Fork(ForkInitResult {
                blocks: Vec::new(),
                core_blocks: Vec::new(),
            }),
            ThreadHookStage::PreResponseGate => HookOutcome::Gate(PluginGateDecision::Proceed),
            ThreadHookStage::TurnSettled
            | ThreadHookStage::ThreadClosed
            | ThreadHookStage::InboxDelivered => HookOutcome::Observed,
        }
    }
    fn startup(&self, ctx: &BotStartupCtx) -> Result<(), PluginError> {
        self.state.log("startup");
        if self.state.spawn_fail_startup.swap(false, Ordering::SeqCst) {
            let spec = TaskSpec {
                bot_id: ctx.bot_id.clone(),
                title: "owned-cleanup".to_owned(),
                origin: TaskOrigin::Fresh,
                options: ForkOptions {
                    origin: ThreadOrigin::Automated,
                    durability: agos_thread::Durability::Ephemeral,
                    ownership: Ownership::BotRootDetached,
                    priority: PriorityPolicy::EqualSource,
                    driver: None,
                    tool_policy: ToolPolicy::All,
                    task_tag: None,
                    budgets: TaskBudgets::default(),
                    hint: None,
                },
            };
            let thread_id = ctx.host.spawn_task_thread(spec).map_err(|error| {
                PluginError::new(PluginErrorKind::LifecycleFailed, error.to_string())
            })?;
            self.state.spawned.lock().unwrap().push(thread_id);
            let fired = Arc::clone(&self.state.timer_fired);
            let _ = ctx.host.schedule_callback(
                Timestamp::from_unix_millis(ctx.now.as_unix_millis().saturating_add(100)),
                Box::new(move || fired.store(true, Ordering::SeqCst)),
            );
            return Err(PluginError::new(
                PluginErrorKind::LifecycleFailed,
                "planned startup failure after side effects",
            ));
        }
        Ok(())
    }
    fn on_bot_deleted(&self, ctx: &BotDeleteCtx) {
        self.state.log(format!("on_bot_deleted:{}", ctx.bot_id));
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
        }
        Ok(())
    }
}

struct FollowTool {
    state: FollowState,
}

impl ToolSource for FollowTool {
    fn specs(&self, _ctx: &TaskContext) -> Vec<ToolSpec> {
        let call = self.state.specs_calls.fetch_add(1, Ordering::SeqCst);
        vec![ToolSpec::new(
            ToolName::new(format!("follow_tool_v{call}")),
            JsonValue::Object(Default::default()),
        )]
    }
    fn start(&self, call: ToolCallRequest, _ctx: &TaskContext) -> Result<ToolExecution, ToolError> {
        self.state.tool_starts.fetch_add(1, Ordering::SeqCst);
        Ok(ToolExecution::ok("tool-ok").with_result(JsonValue::Object(
            [(
                "name".to_owned(),
                JsonValue::String(call.tool_name.as_str().to_owned()),
            )]
            .into_iter()
            .collect(),
        )))
    }
}

// Factory whose open blocks on a Condvar to prove per-Bot lifecycle serialization.
struct BlockingFactory {
    manifest: PluginManifest,
    entered: Arc<(Mutex<bool>, Condvar)>,
    release: Arc<(Mutex<bool>, Condvar)>,
}

impl PluginFactory for BlockingFactory {
    fn manifest(&self) -> PluginManifest {
        self.manifest.clone()
    }
    fn validate_config(&self, config: &JsonValue) -> Result<(), PluginError> {
        agos_domain::validate_plugin_config(config).map_err(PluginError::invalid_config)
    }
    fn open(&self, _ctx: PluginOpenCtx) -> Result<Arc<dyn BotPlugin>, PluginOpenError> {
        {
            let (lock, cv) = &*self.entered;
            let mut entered = lock.lock().unwrap();
            *entered = true;
            cv.notify_all();
        }
        {
            let (lock, cv) = &*self.release;
            let mut released = lock.lock().unwrap();
            while !*released {
                released = cv.wait(released).unwrap();
            }
        }
        Ok(Arc::new(FollowPlugin {
            state: FollowState::new(self.manifest.id.as_str()),
        }))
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

fn try_assemble(
    db: &TempDb,
    driver: Arc<dyn ModelDriver>,
    clock: &Arc<ManualClock>,
    ids: &Arc<DeterministicIdGenerator>,
    factories: Vec<Arc<dyn PluginFactory>>,
    defaults: Vec<BotPluginRegistration>,
) -> Result<Kernel, KernelError> {
    let ports = new_ports(&db.path, driver, clock, ids, RuntimeHostConfig::default())
        .with_plugin_data_root(db.dir.clone())
        .with_default_plugins(defaults);
    let registry = PluginRegistry::try_from_factories(factories).expect("registry");
    Kernel::assemble(ports, registry)
}

fn assemble_paused(
    db: &TempDb,
    driver: Arc<dyn ModelDriver>,
    clock: &Arc<ManualClock>,
    ids: &Arc<DeterministicIdGenerator>,
    factories: Vec<Arc<dyn PluginFactory>>,
    defaults: Vec<BotPluginRegistration>,
    queue_capacity: usize,
) -> Kernel {
    let storage = Storage::open_with_options(
        &db.path,
        StorageOptions {
            queue_capacity,
            manual_writer: false,
        },
    )
    .expect("open paused storage");
    storage.pause_writer();
    let clock_trait: Arc<dyn HostClock> = Arc::clone(clock) as Arc<dyn HostClock>;
    let ids_trait: Arc<dyn IdGenerator> = Arc::clone(ids) as Arc<dyn IdGenerator>;
    let ports = KernelPorts::new(
        storage,
        driver,
        clock_trait,
        ids_trait,
        RuntimeHostConfig::default(),
    )
    .with_plugin_data_root(db.dir.clone())
    .with_default_plugins(defaults);
    let registry = PluginRegistry::try_from_factories(factories).expect("registry");
    Kernel::assemble(ports, registry).expect("assemble paused")
}

fn wait_log(state: &FollowState, needle: &str, count: usize) -> bool {
    wait_until(Duration::from_secs(5), || {
        state.logs_matching(needle) >= count
    })
}

#[test]
fn followup_b1_once_settle_close_terminate_delete_bot_and_ephemeral_retire() {
    // INV-PLG-6 / INV-THR-6: terminate/delete/bot-delete/ephemeral retire emit
    // plugin TurnSettled/ThreadClosed exactly once and stay persistable.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let main = RoutingDriver::new("main");
    let gate = BlockGate::new();
    main.push_main(TestReply::Block {
        gate: Arc::clone(&gate),
        text: "blocked".to_owned(),
    });
    let state = FollowState::new("probe");
    let factory = Arc::new(FollowFactory {
        state: state.clone(),
    });
    let kernel = assemble(
        &db,
        Arc::clone(&main) as Arc<dyn ModelDriver>,
        &clock,
        &ids,
        vec![factory],
        vec![registration("probe")],
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("t".to_owned()), None)
        .unwrap();
    kernel
        .send(
            &thread,
            make_user_item(&*ids, &clock, "hello", Delivery::Steer, true),
        )
        .unwrap();
    assert!(gate.wait_entered(Duration::from_secs(5)));
    kernel
        .terminate_thread(&thread, Some("stop".to_owned()))
        .unwrap();
    assert!(wait_log(&state, &format!("hook:turn_settled:{thread}"), 1));
    assert!(wait_log(&state, &format!("hook:thread_closed:{thread}"), 1));
    let handle = kernel.thread_handle(&thread).unwrap();
    let ledger = handle.core_ledger();
    assert_eq!(
        ledger
            .iter()
            .filter(|record| record.stage == CoreHookStage::TurnSettled)
            .count(),
        1
    );
    assert_eq!(
        ledger
            .iter()
            .filter(|record| record.stage == CoreHookStage::ThreadClosed)
            .count(),
        1
    );
    kernel.flush_storage().unwrap();

    // Active root on Bot delete cascade: terminate/delete settle + close once.
    let gate2 = BlockGate::new();
    main.push_main(TestReply::Block {
        gate: Arc::clone(&gate2),
        text: "blocked2".to_owned(),
    });
    let thread2 = kernel
        .create_thread(&bot_id, Some("t2".to_owned()), None)
        .unwrap();
    kernel
        .send(
            &thread2,
            make_user_item(&*ids, &clock, "again", Delivery::Steer, true),
        )
        .unwrap();
    assert!(gate2.wait_entered(Duration::from_secs(5)));
    kernel.delete_bot(&bot_id, Some("bye".to_owned())).unwrap();
    let handle2 = kernel.thread_handle(&thread2).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        let ledger = handle2.core_ledger();
        ledger
            .iter()
            .filter(|record| record.stage == CoreHookStage::TurnSettled)
            .count()
            == 1
            && ledger
                .iter()
                .filter(|record| record.stage == CoreHookStage::ThreadClosed)
                .count()
                == 1
    }));
    kernel.flush_storage().unwrap();
    kernel.shutdown().unwrap();
    drop(handle);
    drop(handle2);
    drop(kernel);
    let reopened = agos_storage::Storage::open(&db.path).unwrap();
    reopened.load_history_graph().unwrap();
    let record = reopened
        .get_thread(&thread)
        .unwrap()
        .expect("thread persisted");
    assert!(
        record
            .core_ledger
            .iter()
            .any(|r| r.stage == CoreHookStage::ThreadClosed)
    );
    let record2 = reopened
        .get_thread(&thread2)
        .unwrap()
        .expect("thread2 persisted");
    assert!(
        record2
            .core_ledger
            .iter()
            .any(|r| r.stage == CoreHookStage::TurnSettled),
        "ledger={:?} diag={:?}",
        record2.core_ledger,
        reopened.diagnostics()
    );
    assert!(
        record2
            .core_ledger
            .iter()
            .any(|r| r.stage == CoreHookStage::ThreadClosed)
    );

    // Ephemeral retire runs plugin TurnSettled + ThreadClosed without storage.
    let db2 = TempDb::new();
    let state2 = FollowState::new("probe");
    let main2 = RoutingDriver::new("main");
    let kernel2 = assemble(
        &db2,
        Arc::clone(&main2) as Arc<dyn ModelDriver>,
        &clock,
        &ids,
        vec![Arc::new(FollowFactory {
            state: state2.clone(),
        })],
        vec![registration("probe")],
    );
    let bot2 = kernel2.create_bot(None, None).unwrap();
    let ephemeral = kernel2
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot2,
            title: "ephemeral".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: agos_thread::Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                ..ForkOptions::default()
            },
        })
        .unwrap();
    kernel2.hook_host().retire_thread(&ephemeral).unwrap();
    assert!(wait_log(
        &state2,
        &format!("hook:thread_closed:{ephemeral}"),
        1
    ));
    assert_eq!(
        state2.logs_matching(&format!("hook:thread_closed:{ephemeral}")),
        1
    );
    assert!(wait_log(&state2, &format!("converge:{ephemeral}"), 1));
    let logs = state2.logs.lock().unwrap().clone();
    let cancel = logs
        .iter()
        .position(|entry| entry.starts_with(&format!("cancel_work:{ephemeral}:")))
        .expect("ephemeral cancel work log");
    let closed = logs
        .iter()
        .position(|entry| entry == &format!("hook:thread_closed:{ephemeral}"))
        .expect("ephemeral thread closed log");
    let converge = logs
        .iter()
        .position(|entry| entry == &format!("converge:{ephemeral}"))
        .expect("ephemeral converge log");
    assert!(cancel < closed && closed < converge, "logs: {logs:?}");
    kernel2.shutdown().unwrap();
}

#[test]
fn followup_b4_lifecycle_lock_attached_all_threads_and_startup_rollback_cleanup() {
    // INV-PLG-2 / INV-KER-2: per-Bot lifecycle lock serializes registration;
    // Attached covers all existing threads sorted; startup failure cleans owned
    // tasks and timers and leaves no plugin state.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let driver = mock_driver(vec![]);
    let probe_state = FollowState::new("probe2");
    let probe = Arc::new(FollowFactory {
        state: probe_state.clone(),
    });
    let entered = Arc::new((Mutex::new(false), Condvar::new()));
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let blocker = Arc::new(BlockingFactory {
        manifest: PluginManifest::new(
            PluginId::new("blocker").unwrap(),
            PluginVersion::new(1, 0, 0),
            BTreeSet::from([Capability::SystemPrompt]),
            BTreeSet::new(),
        ),
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    });
    let cleanup_state = FollowState::new("cleanup");
    cleanup_state
        .spawn_fail_startup
        .store(true, Ordering::SeqCst);
    let cleanup = Arc::new(FollowFactory {
        state: cleanup_state.clone(),
    });
    let kernel = assemble(
        &db,
        driver,
        &clock,
        &ids,
        vec![probe.clone(), blocker.clone(), cleanup.clone()],
        vec![],
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("main".to_owned()), None)
        .unwrap();
    let ephemeral = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "owned".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: agos_thread::Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                ..ForkOptions::default()
            },
        })
        .unwrap();

    // Thread 1 acquires the per-Bot lock and blocks inside blocker.open.
    let kernel = Arc::new(kernel);
    let k1 = Arc::clone(&kernel);
    let bot1 = bot_id.clone();
    let t1 = std::thread::spawn(move || k1.register_bot_plugin(&bot1, registration("blocker")));
    {
        let (lock, cv) = &*entered;
        let mut guard = lock.lock().unwrap();
        while !*guard {
            guard = cv.wait(guard).unwrap();
        }
    }
    let (done_tx, done_rx) = mpsc::channel();
    let k2 = Arc::clone(&kernel);
    let bot2 = bot_id.clone();
    let t2 = std::thread::spawn(move || {
        let result = k2.register_bot_plugin(&bot2, registration("probe2"));
        let _ = done_tx.send(result.is_ok());
    });
    assert!(
        done_rx.recv_timeout(Duration::from_millis(100)).is_err(),
        "second registration must wait for the per-Bot lifecycle lock"
    );
    {
        let (lock, cv) = &*release;
        let mut guard = lock.lock().unwrap();
        *guard = true;
        cv.notify_all();
    }
    t1.join().unwrap().unwrap();
    assert!(done_rx.recv_timeout(Duration::from_secs(5)).unwrap());
    t2.join().unwrap();
    let plugins = kernel.bot_plugin_list(&bot_id).unwrap();
    assert_eq!(plugins.len(), 2);
    // Attached saw every existing thread (durable + ephemeral) in thread_id order.
    let attached: Vec<String> = probe_state
        .sources
        .lock()
        .unwrap()
        .iter()
        .filter(|(event, _, _, _)| event == "attached")
        .map(|(_, thread_id, source, _)| {
            assert!(!source);
            thread_id.clone()
        })
        .collect();
    let mut expected = vec![thread.as_str().to_owned(), ephemeral.as_str().to_owned()];
    expected.sort();
    assert_eq!(attached, expected);

    // Startup failure after spawning an owned task and timer rolls everything back.
    let err = kernel
        .register_bot_plugin(&bot_id, registration("cleanup"))
        .unwrap_err();
    assert!(matches!(err, KernelError::Plugin(_)));
    assert!(
        !kernel
            .bot_plugin_list(&bot_id)
            .unwrap()
            .iter()
            .any(|plugin| plugin.plugin_id.as_str() == "cleanup")
    );
    let spawned = cleanup_state.spawned.lock().unwrap().clone();
    assert_eq!(spawned.len(), 1);
    assert!(kernel.get_thread(&spawned[0]).is_err());
    clock.advance_ms(1_000);
    kernel.notify_clock_changed();
    std::thread::sleep(Duration::from_millis(40));
    assert!(!cleanup_state.timer_fired.load(Ordering::SeqCst));
    assert!(
        cleanup_state
            .logs
            .lock()
            .unwrap()
            .iter()
            .any(|entry| entry == "shutdown:plugin_unregistered")
    );
    kernel.shutdown().unwrap();
}

#[test]
fn followup_b5_generation_snapshot_cache_and_inflight_tool_dispatch() {
    // INV-PLG-4 / INV-KER-4: static sections/tool specs are materialized once per
    // generation, byte-identical across threads, and an in-flight request keeps
    // its old tool snapshot after unregister.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let main = RoutingDriver::new("main");
    main.push_main(TestReply::Text("one".to_owned()));
    main.push_main(TestReply::Text("two".to_owned()));
    let state = FollowState::new("probe");
    state.changing_sections.store(true, Ordering::SeqCst);
    state.tool_enabled.store(true, Ordering::SeqCst);
    let kernel = assemble(
        &db,
        Arc::clone(&main) as Arc<dyn ModelDriver>,
        &clock,
        &ids,
        vec![Arc::new(FollowFactory {
            state: state.clone(),
        })],
        vec![registration("probe")],
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let t1 = kernel
        .create_thread(&bot_id, Some("one".to_owned()), None)
        .unwrap();
    let t2 = kernel
        .create_thread(&bot_id, Some("two".to_owned()), None)
        .unwrap();
    for t in [&t1, &t2] {
        kernel
            .send(
                t,
                make_user_item(&*ids, &clock, "hello", Delivery::Steer, true),
            )
            .unwrap();
    }
    assert!(wait_until(Duration::from_secs(5), || {
        main.inputs("main").len() == 2
    }));
    let inputs = main.inputs("main");
    assert_eq!(inputs.len(), 2);
    assert_eq!(inputs[0].system_sections(), inputs[1].system_sections());
    assert!(inputs[0].system_sections()[0].content.contains("call 0"));
    assert_eq!(inputs[0].tool_names(), inputs[1].tool_names());
    assert_eq!(inputs[0].tool_names(), vec!["follow_tool_v0".to_owned()]);
    assert_eq!(state.sections_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.specs_calls.load(Ordering::SeqCst), 1);
    kernel.shutdown().unwrap();

    // In-flight old tool snapshot survives dynamic unregister until dispatch.
    let db2 = TempDb::new();
    let main2 = RoutingDriver::new("main");
    let gate = BlockGate::new();
    main2.push_main(TestReply::BlockToolCalls {
        gate: Arc::clone(&gate),
        calls: vec![("follow_tool_v0".to_owned(), "{}".to_owned())],
    });
    main2.push_main(TestReply::Text("after-tool".to_owned()));
    let state2 = FollowState::new("probe");
    state2.tool_enabled.store(true, Ordering::SeqCst);
    let kernel2 = assemble(
        &db2,
        Arc::clone(&main2) as Arc<dyn ModelDriver>,
        &clock,
        &ids,
        vec![Arc::new(FollowFactory {
            state: state2.clone(),
        })],
        vec![registration("probe")],
    );
    let bot2 = kernel2.create_bot(None, None).unwrap();
    let thread2 = kernel2
        .create_thread(&bot2, Some("main".to_owned()), None)
        .unwrap();
    kernel2
        .send(
            &thread2,
            make_user_item(&*ids, &clock, "use tool", Delivery::Steer, true),
        )
        .unwrap();
    assert!(gate.wait_entered(Duration::from_secs(5)));
    kernel2
        .unregister_bot_plugin(&bot2, &PluginId::new("probe").unwrap())
        .unwrap();
    gate.release();
    let ok = wait_until(Duration::from_secs(5), || {
        kernel2
            .thread_history(&bot2, &thread2, HistoryQuery::default())
            .map(|snapshot| {
                snapshot.page.messages.iter().any(|message| {
                    message.content.iter().any(|block| {
                        matches!(
                            block,
                            ContentBlock::ToolResult { content, is_error: false, .. }
                                if content == "tool-ok"
                        )
                    })
                })
            })
            .unwrap_or(false)
    });
    assert!(ok, "tool result missing after old snapshot dispatch");
    kernel2.flush_storage().unwrap();
    assert_eq!(state2.tool_starts.load(Ordering::SeqCst), 1);
    assert_eq!(
        state2.logs_matching(&format!("hook:first_model_request:{thread2}")),
        1,
        "FirstModelRequest hook is once per root turn across tool continuation"
    );
    kernel2.shutdown().unwrap();
}

#[test]
fn followup_s6_source_context_panic_mismatch_and_lifecycle_failure() {
    // INV-PLG-2 / INV-PLG-6: lifecycle ctx.source is populated for Forking and
    // Restoring; hook panic/outcome mismatch isolate and record once; lifecycle
    // failure/panic is fail-closed.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let main = RoutingDriver::new("main");
    main.push_main(TestReply::Text("answer".to_owned()));
    main.push_main(TestReply::Text("answer2".to_owned()));
    let state = FollowState::new("probe");
    state.block_first.store(true, Ordering::SeqCst);
    let factory = Arc::new(FollowFactory {
        state: state.clone(),
    });
    let kernel = assemble(
        &db,
        Arc::clone(&main) as Arc<dyn ModelDriver>,
        &clock,
        &ids,
        vec![factory.clone()],
        vec![registration("probe")],
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let root = kernel
        .create_thread(&bot_id, Some("root".to_owned()), None)
        .unwrap();
    *state.panic_lifecycle.lock().unwrap() = Some(ThreadLifecycleEvent::Creating);
    assert!(
        kernel
            .create_thread(&bot_id, Some("bad".to_owned()), None)
            .is_err()
    );
    *state.panic_lifecycle.lock().unwrap() = None;
    let fork = kernel
        .fork_thread(root.clone(), ForkOptions::default())
        .unwrap();
    let fork2 = kernel
        .fork_thread(fork.clone(), ForkOptions::default())
        .unwrap();
    *state.panic_lifecycle.lock().unwrap() = Some(ThreadLifecycleEvent::Forking);
    assert!(
        kernel
            .fork_thread(root.clone(), ForkOptions::default())
            .is_err()
    );
    *state.panic_lifecycle.lock().unwrap() = None;
    let forking: Vec<_> = state
        .sources
        .lock()
        .unwrap()
        .iter()
        .filter(|(event, _, _, _)| event == "forking")
        .cloned()
        .collect();
    assert!(
        forking
            .iter()
            .any(|(_, thread, source, point)| { thread == fork.as_str() && *source && *point })
    );
    // Fork-of-fork writes its own ForkInit ledger while source ledger is immutable.
    let fork2_ledger = kernel.thread_handle(&fork2).unwrap().core_ledger();
    assert!(fork2_ledger.iter().any(|record| {
        record.stage == CoreHookStage::ForkInit && record.scope == CoreHookScope::Thread
    }));
    let fork1_point = kernel.thread_handle(&fork).unwrap().capture_fork_point();
    assert!(!fork1_point.core_ledger.is_empty());
    assert!(
        fork1_point
            .core_ledger
            .iter()
            .all(|record| record.stage == CoreHookStage::ThreadInit)
    );

    // Hook panic is isolated and records Failed once; model still answers.
    *state.panic_hook.lock().unwrap() = Some(ThreadHookStage::FirstModelRequest);
    kernel
        .send(
            &root,
            make_user_item(&*ids, &clock, "panic", Delivery::Steer, true),
        )
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel
            .thread_history(&bot_id, &root, HistoryQuery::default())
            .map(|s| {
                s.page.messages.iter().any(|m| {
                    m.content
                        .iter()
                        .any(|b| b.text_content().is_some_and(|t| t.contains("answer")))
                })
            })
            .unwrap_or(false)
    }));
    let handle = kernel.thread_handle(&root).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        handle.core_ledger().iter().any(|record| {
            record.stage == CoreHookStage::FirstModelRequest
                && record.outcome == CoreHookOutcome::Failed
        })
    }));
    *state.panic_hook.lock().unwrap() = None;
    // Outcome mismatch is discarded and records Empty once for a new root turn.
    *state.mismatch_hook.lock().unwrap() = Some(ThreadHookStage::FirstModelRequest);
    kernel
        .send(
            &root,
            make_user_item(&*ids, &clock, "mismatch", Delivery::Steer, true),
        )
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel
            .thread_history(&bot_id, &root, HistoryQuery::default())
            .map(|s| {
                s.page.messages.iter().any(|m| {
                    m.content
                        .iter()
                        .any(|b| b.text_content().is_some_and(|t| t.contains("answer2")))
                })
            })
            .unwrap_or(false)
    }));
    assert!(wait_until(Duration::from_secs(5), || {
        handle
            .core_ledger()
            .iter()
            .filter(|record| record.stage == CoreHookStage::FirstModelRequest)
            .count()
            >= 2
    }));
    assert!(handle.core_ledger().iter().any(|record| {
        record.stage == CoreHookStage::FirstModelRequest && record.outcome == CoreHookOutcome::Empty
    }));

    // Restoring source is populated from fork metadata after restart.
    kernel.flush_storage().unwrap();
    kernel.shutdown().unwrap();
    drop(kernel);
    let restored_state = FollowState::new("probe");
    let factory2 = Arc::new(FollowFactory {
        state: restored_state.clone(),
    });
    let driver = mock_driver(vec![]);
    let kernel2 = assemble(&db, driver, &clock, &ids, vec![factory2], vec![]);
    let restoring = restored_state.sources.lock().unwrap().clone();
    assert!(restoring.iter().any(|(event, thread, source, _)| {
        event == "restoring" && thread == root.as_str() && !*source
    }));
    assert!(restoring.iter().any(|(event, thread, source, _)| {
        event == "restoring" && thread == fork.as_str() && *source
    }));
    kernel2.shutdown().unwrap();
}

#[test]
fn followup_s3_host_deleted_cross_bot_and_own_ledger_scope() {
    // INV-PLG-3 / INV-PLG-5: PluginHost rejects cross-Bot and deleted-Bot access
    // and returns only the calling plugin's own ledger records.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let main = RoutingDriver::new("main");
    main.push_main(TestReply::Text("answer".to_owned()));
    let state_a = FollowState::new("probe");
    let state_b = FollowState::new("probe2");
    let kernel = assemble(
        &db,
        Arc::clone(&main) as Arc<dyn ModelDriver>,
        &clock,
        &ids,
        vec![
            Arc::new(FollowFactory {
                state: state_a.clone(),
            }),
            Arc::new(FollowFactory {
                state: state_b.clone(),
            }),
        ],
        vec![registration("probe"), registration("probe2")],
    );
    let bot_a = kernel.create_bot(None, None).unwrap();
    let host_a = state_a.host.lock().unwrap().clone().expect("host a");
    let host_b = state_b.host.lock().unwrap().clone().expect("host b");
    let bot_b = kernel.create_bot(None, None).unwrap();
    let host_b_bot_b = state_b.host.lock().unwrap().clone().expect("host b bot b");
    let thread_a = kernel
        .create_thread(&bot_a, Some("a".to_owned()), None)
        .unwrap();
    let thread_b = kernel
        .create_thread(&bot_b, Some("b".to_owned()), None)
        .unwrap();
    kernel
        .send(
            &thread_a,
            make_user_item(&*ids, &clock, "hello", Delivery::Steer, true),
        )
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel
            .thread_history(&bot_a, &thread_a, HistoryQuery::default())
            .map(|s| {
                s.page.messages.iter().any(|m| {
                    m.content
                        .iter()
                        .any(|b| b.text_content().is_some_and(|t| t.contains("answer")))
                })
            })
            .unwrap_or(false)
    }));
    assert!(host_a.thread_info(&thread_b).is_err());
    assert!(
        host_a
            .register_thread_hooks(&thread_b, ThreadHookMask::default())
            .is_err()
    );
    assert!(host_b_bot_b.thread_info(&thread_a).is_err());
    assert!(
        host_b_bot_b
            .register_thread_hooks(&thread_a, ThreadHookMask::default())
            .is_err()
    );
    let ledger_a = host_a
        .hook_ledger(&thread_a, &HookLedgerQuery::default())
        .unwrap();
    assert!(!ledger_a.is_empty());
    assert!(ledger_a.iter().all(|record| matches!(
        &record.owner,
        CoreHookOwner::Plugin { plugin_id } if plugin_id == "probe"
    )));
    let ledger_b = host_b
        .hook_ledger(&thread_a, &HookLedgerQuery::default())
        .unwrap();
    assert!(!ledger_b.is_empty());
    assert!(ledger_b.iter().all(|record| matches!(
        &record.owner,
        CoreHookOwner::Plugin { plugin_id } if plugin_id == "probe2"
    )));
    kernel.delete_bot(&bot_a, Some("bye".to_owned())).unwrap();
    assert!(matches!(
        kernel.bot_plugin_list(&bot_a),
        Err(KernelError::Conflict(_))
    ));
    assert!(host_a.list_threads().is_err());
    assert!(host_a.thread_info(&thread_a).is_err());
    assert!(host_a.data_dir().is_err());
    kernel.delete_bot(&bot_b, Some("bye2".to_owned())).unwrap();
    assert!(host_b_bot_b.list_threads().is_err());
    assert!(host_b_bot_b.data_dir().is_err());
    kernel.shutdown().unwrap();
}

#[test]
fn followup_s2_precommit_guard_cached_marker_and_open_validation_cleanup() {
    // INV-PLG-2 / INV-PLG-4: pre-commit host mutations are rejected, marker checks
    // use cached sections, and post-open validation/tool_source panic shuts down.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let guard_state = FollowState::new("probe");
    guard_state.precommit_guard.store(true, Ordering::SeqCst);
    let kernel = assemble(
        &db,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![Arc::new(FollowFactory {
            state: guard_state.clone(),
        })],
        vec![registration("probe")],
    );
    kernel.create_bot(None, None).unwrap();
    let results = guard_state.precommit_guard_results.lock().unwrap().clone();
    assert_eq!(results, vec![true, true, true]);
    kernel.shutdown().unwrap();

    // Registering a second plugin does not re-invoke existing plugin callbacks.
    let db2 = TempDb::new();
    let state1 = FollowState::new("probe");
    state1.changing_sections.store(true, Ordering::SeqCst);
    let state2 = FollowState::new("probe2");
    state2.changing_sections.store(true, Ordering::SeqCst);
    let kernel2 = assemble(
        &db2,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![
            Arc::new(FollowFactory {
                state: state1.clone(),
            }),
            Arc::new(FollowFactory {
                state: state2.clone(),
            }),
        ],
        vec![registration("probe")],
    );
    let bot_id = kernel2.create_bot(None, None).unwrap();
    assert_eq!(state1.sections_calls.load(Ordering::SeqCst), 1);
    kernel2
        .register_bot_plugin(&bot_id, registration("probe2"))
        .unwrap();
    assert_eq!(
        state1.sections_calls.load(Ordering::SeqCst),
        1,
        "existing plugin system_sections callback must not run during duplicate marker validation"
    );
    assert_eq!(state2.sections_calls.load(Ordering::SeqCst), 1);
    kernel2.shutdown().unwrap();

    // Post-open static validation failure shuts the opened plugin down.
    let db3 = TempDb::new();
    let mut bad = FollowState::new("bad");
    bad.manifest = PluginManifest::new(
        PluginId::new("bad").unwrap(),
        PluginVersion::new(1, 0, 0),
        BTreeSet::new(),
        BTreeSet::new(),
    );
    let kernel3 = assemble(
        &db3,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![Arc::new(FollowFactory { state: bad.clone() })],
        vec![registration("bad")],
    );
    assert!(kernel3.create_bot(None, None).is_err());
    assert!(bad.logs_matching("shutdown:plugin_unregistered") >= 1);
    assert!(kernel3.list_bots().unwrap().is_empty());
    kernel3.shutdown().unwrap();

    // tool_source panic is isolated, rolls back and shuts the plugin down.
    let db4 = TempDb::new();
    let panic_state = FollowState::new("probe");
    panic_state.tool_enabled.store(true, Ordering::SeqCst);
    panic_state.panic_tool_source.store(true, Ordering::SeqCst);
    let kernel4 = assemble(
        &db4,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![Arc::new(FollowFactory {
            state: panic_state.clone(),
        })],
        vec![registration("probe")],
    );
    assert!(kernel4.create_bot(None, None).is_err());
    assert!(panic_state.logs_matching("shutdown:plugin_unregistered") >= 1);
    assert!(kernel4.list_bots().unwrap().is_empty());
    kernel4.shutdown().unwrap();
}

#[test]
fn followup_s1_non_leaf_ephemeral_retire_is_noop_preserving_state() {
    // INV-THR-4 / INV-PLG-6: retiring a non-leaf ephemeral node fails without
    // changing lifecycle, active state, or subscriptions.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let kernel = assemble(
        &db,
        mock_driver(vec![]),
        &clock,
        &ids,
        Vec::new(),
        Vec::new(),
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let parent = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "parent".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: agos_thread::Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                ..ForkOptions::default()
            },
        })
        .unwrap();
    let child = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id,
            title: "child".to_owned(),
            origin: TaskOrigin::ForkFrom {
                source: parent.clone(),
            },
            options: ForkOptions {
                origin: ThreadOrigin::Automated,
                durability: agos_thread::Durability::Ephemeral,
                ownership: Ownership::SourceSubthread,
                ..ForkOptions::default()
            },
        })
        .unwrap();
    kernel.hook_host().retire_thread(&parent).unwrap();
    let parent_handle = kernel
        .thread_handle(&parent)
        .expect("parent still registered");
    assert_eq!(parent_handle.lifecycle_state(), LifecycleState::Active);
    assert!(kernel.get_thread(&child).is_ok());
    kernel.hook_host().retire_thread(&child).unwrap();
    assert!(kernel.thread_handle(&child).is_none());
    kernel.hook_host().retire_thread(&parent).unwrap();
    assert!(kernel.thread_handle(&parent).is_none());
    kernel.shutdown().unwrap();
}

#[test]
fn followup_s4_dropped_bot_event_rolls_back_create_register_unregister_delete() {
    // INV-PLG-2 / INV-KER-2: dropped bot event enqueues are errors and roll back
    // memory state instead of committing without persistence.
    let clock = manual_clock();
    let ids = deterministic_ids();

    // Create dropped: second bot.created is dropped due to full paused queue.
    let db_create = TempDb::new();
    let kernel_create = assemble_paused(
        &db_create,
        mock_driver(vec![]),
        &clock,
        &ids,
        Vec::new(),
        Vec::new(),
        1,
    );
    kernel_create.create_bot(None, None).unwrap();
    assert!(kernel_create.create_bot(None, None).is_err());
    assert_eq!(kernel_create.list_bots().unwrap().len(), 1);

    // Register dropped: bot.created fills the single queue slot.
    let db_register = TempDb::new();
    let reg_state = FollowState::new("probe");
    let kernel_register = assemble_paused(
        &db_register,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![Arc::new(FollowFactory {
            state: reg_state.clone(),
        })],
        Vec::new(),
        1,
    );
    let bot_register = kernel_register.create_bot(None, None).unwrap();
    assert!(
        kernel_register
            .register_bot_plugin(&bot_register, registration("probe"))
            .is_err()
    );
    assert!(
        kernel_register
            .bot_plugin_list(&bot_register)
            .unwrap()
            .is_empty()
    );
    assert!(reg_state.logs_matching("shutdown:plugin_unregistered") >= 1);

    // Unregister dropped: bot.created + plugin_registered fill capacity 2.
    let db_unregister = TempDb::new();
    let unreg_state = FollowState::new("probe");
    let kernel_unregister = assemble_paused(
        &db_unregister,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![Arc::new(FollowFactory {
            state: unreg_state.clone(),
        })],
        Vec::new(),
        2,
    );
    let bot_unreg = kernel_unregister.create_bot(None, None).unwrap();
    kernel_unregister
        .register_bot_plugin(&bot_unreg, registration("probe"))
        .unwrap();
    assert!(
        kernel_unregister
            .unregister_bot_plugin(&bot_unreg, &PluginId::new("probe").unwrap())
            .is_err()
    );
    assert_eq!(
        kernel_unregister.bot_plugin_list(&bot_unreg).unwrap().len(),
        1
    );
    assert_eq!(unreg_state.logs_matching("shutdown:plugin_unregistered"), 0);

    // Delete dropped: bot.created + thread init fill capacity 2.
    let db_delete = TempDb::new();
    let kernel_delete = assemble_paused(
        &db_delete,
        mock_driver(vec![]),
        &clock,
        &ids,
        Vec::new(),
        Vec::new(),
        2,
    );
    let bot_delete = kernel_delete.create_bot(None, None).unwrap();
    let _thread = kernel_delete
        .create_thread(&bot_delete, Some("t".to_owned()), None)
        .unwrap();
    assert!(kernel_delete.delete_bot(&bot_delete, None).is_err());
    assert!(!kernel_delete.get_bot(&bot_delete).unwrap().is_deleted());
    assert!(
        !kernel_delete
            .create_thread(&bot_delete, Some("still-live".to_owned()), None)
            .is_err()
    );
}

#[test]
fn followup_s6_restoring_failure_and_panic_rollback_closes_plugins() {
    // INV-PLG-2 / INV-KER-2: Restoring lifecycle failure or panic fails closed,
    // shuts opened plugin instances, and never marks recovery done.
    for panic in [false, true] {
        let db = TempDb::new();
        let clock = manual_clock();
        let ids = deterministic_ids();
        let base_state = FollowState::new("probe");
        let kernel = assemble(
            &db,
            mock_driver(vec![]),
            &clock,
            &ids,
            vec![Arc::new(FollowFactory {
                state: base_state.clone(),
            })],
            vec![registration("probe")],
        );
        let bot_id = kernel.create_bot(None, None).unwrap();
        let _thread = kernel
            .create_thread(&bot_id, Some("restore".to_owned()), None)
            .unwrap();
        kernel.flush_storage().unwrap();
        kernel.shutdown().unwrap();
        drop(kernel);

        let state = FollowState::new("probe");
        if panic {
            *state.panic_lifecycle.lock().unwrap() = Some(ThreadLifecycleEvent::Restoring);
        } else {
            *state.fail_lifecycle.lock().unwrap() = Some(ThreadLifecycleEvent::Restoring);
        }
        let result = try_assemble(
            &db,
            mock_driver(vec![]),
            &clock,
            &ids,
            vec![Arc::new(FollowFactory {
                state: state.clone(),
            })],
            Vec::new(),
        );
        assert!(
            result.is_err(),
            "restoring panic={panic} must fail assembly"
        );
        assert!(state.logs_matching("shutdown:service_shutdown") >= 1);
    }
}

#[test]
fn followup_s6_concurrent_register_delete_and_unregister_delete_serialize() {
    // INV-PLG-2: per-Bot lifecycle lock serializes register/unregister/delete.
    let clock = manual_clock();
    let ids = deterministic_ids();
    let db = TempDb::new();
    let entered = Arc::new((Mutex::new(false), Condvar::new()));
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let blocker = Arc::new(BlockingFactory {
        manifest: PluginManifest::new(
            PluginId::new("blocker").unwrap(),
            PluginVersion::new(1, 0, 0),
            BTreeSet::from([Capability::SystemPrompt]),
            BTreeSet::new(),
        ),
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    });
    let kernel = Arc::new(assemble(
        &db,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![blocker],
        Vec::new(),
    ));
    let bot_id = kernel.create_bot(None, None).unwrap();
    let k1 = Arc::clone(&kernel);
    let bot1 = bot_id.clone();
    let reg = std::thread::spawn(move || k1.register_bot_plugin(&bot1, registration("blocker")));
    {
        let (lock, cv) = &*entered;
        let mut guard = lock.lock().unwrap();
        while !*guard {
            guard = cv.wait(guard).unwrap();
        }
    }
    let (tx, rx) = mpsc::channel();
    let k2 = Arc::clone(&kernel);
    let bot2 = bot_id.clone();
    let del = std::thread::spawn(move || {
        let result = k2.delete_bot(&bot2, Some("concurrent".to_owned()));
        let _ = tx.send(result.is_ok());
    });
    assert!(rx.recv_timeout(Duration::from_millis(100)).is_err());
    {
        let (lock, cv) = &*release;
        let mut guard = lock.lock().unwrap();
        *guard = true;
        cv.notify_all();
    }
    reg.join().unwrap().unwrap();
    assert!(rx.recv_timeout(Duration::from_secs(5)).unwrap());
    del.join().unwrap();
    assert!(kernel.get_bot(&bot_id).unwrap().is_deleted());
    assert!(kernel.bot_plugin_list(&bot_id).is_err());
    kernel.shutdown().unwrap();

    // Concurrent unregister/delete both converge under the same Bot lock.
    let db2 = TempDb::new();
    let state1 = FollowState::new("probe");
    let state2 = FollowState::new("probe2");
    let kernel2 = Arc::new(assemble(
        &db2,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![
            Arc::new(FollowFactory {
                state: state1.clone(),
            }),
            Arc::new(FollowFactory {
                state: state2.clone(),
            }),
        ],
        vec![registration("probe"), registration("probe2")],
    ));
    let bot2 = kernel2.create_bot(None, None).unwrap();
    let k3 = Arc::clone(&kernel2);
    let bot3 = bot2.clone();
    let unregister = std::thread::spawn(move || {
        k3.unregister_bot_plugin(&bot3, &PluginId::new("probe2").unwrap())
    });
    let k4 = Arc::clone(&kernel2);
    let bot4 = bot2.clone();
    let delete = std::thread::spawn(move || k4.delete_bot(&bot4, None));
    let unregister_result = unregister.join().unwrap();
    delete.join().unwrap().unwrap();
    assert!(
        unregister_result.is_ok() || matches!(unregister_result, Err(KernelError::Conflict(_)))
    );
    assert!(kernel2.get_bot(&bot2).unwrap().is_deleted());
    kernel2.shutdown().unwrap();
}
