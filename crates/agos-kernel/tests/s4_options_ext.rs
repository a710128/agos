#![allow(missing_docs)]
mod support;

use agos_domain::*;
use agos_kernel::*;
use agos_model::*;
use agos_runtime_host::HostClock;
use agos_thread::Durability;
use agos_thread::*;
use agos_tools::ToolRuntime;
use agos_tools::fakes::register_fake_echo;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use support::*;

struct NamedDriver {
    name: String,
    model: String,
    inner: MockDriver,
    inputs: Mutex<Vec<ModelInput>>,
}

impl NamedDriver {
    fn new(name: &str, model: &str, steps: Vec<MockStep>) -> Arc<Self> {
        Arc::new(Self {
            name: name.to_owned(),
            model: model.to_owned(),
            inner: MockDriver::new(MockScript::new(steps)),
            inputs: Mutex::new(Vec::new()),
        })
    }

    fn inputs(&self) -> Vec<ModelInput> {
        self.inputs.lock().unwrap().clone()
    }
}

impl ModelDriver for NamedDriver {
    fn driver_name(&self) -> &str {
        &self.name
    }

    fn model_name(&self) -> &str {
        &self.model
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        self.inputs.lock().unwrap().push(input.clone());
        self.inner.stream(input)
    }
}

struct InternalMarkerHook {
    seen: AtomicUsize,
}

impl ContextHook for InternalMarkerHook {
    fn special_proposals(
        &self,
        ctx: &WakeCtx,
        _boundary: SpecialBoundary,
    ) -> Vec<SpecialBlockProposal> {
        if ctx.task_context.is_internal() {
            self.seen.fetch_add(1, Ordering::SeqCst);
        }
        Vec::new()
    }
}

fn ports_with_drivers(
    main: Arc<dyn ModelDriver>,
    background: Option<Arc<dyn ModelDriver>>,
    clock: &Arc<agos_runtime_host::ManualClock>,
    ids: &Arc<DeterministicIdGenerator>,
) -> KernelPorts {
    let storage =
        agos_storage::Storage::open_in_memory_with_options(agos_storage::StorageOptions::default())
            .unwrap();
    let clock_trait: Arc<dyn HostClock> = Arc::clone(clock) as Arc<dyn HostClock>;
    let ids_trait: Arc<dyn IdGenerator> = Arc::clone(ids) as Arc<dyn IdGenerator>;
    KernelPorts::new(
        storage,
        main,
        clock_trait,
        ids_trait,
        RuntimeHostConfig::default(),
    )
    .with_background_driver(background)
    .unwrap()
}

#[test]
fn inv_ker_5_task_options_driver_policy_tag_hint_override() {
    // INV-KER-5 / INV-KER-4 / INV-THR-9: internal tasks use background or override
    // drivers, keep visible tools unfiltered by ToolPolicy with canonical
    // ToolPermissions blocks and dispatch authorization, expose task tags, and unknown/forbidden
    // tool calls return model-visible errors.
    let clock = manual_clock();
    let ids = deterministic_ids();
    let main = NamedDriver::new("main", "main-model", vec![script_response(&["main-ok"])]);
    let bg = NamedDriver::new(
        "bg",
        "bg-model",
        vec![
            script_tool_calls(vec![
                tool_delta(0, "fake_echo", "ping"),
                tool_delta(1, "hidden", "x"),
                tool_delta(2, "missing", "y"),
            ]),
            script_response(&["task-done"]),
        ],
    );
    let over = NamedDriver::new(
        "ovr",
        "ovr-model",
        vec![
            script_tool_calls(vec![tool_delta(0, "missing", "y")]),
            script_response(&["ovr-done"]),
        ],
    );
    let bg_none = NamedDriver::new(
        "bgn",
        "bgn-model",
        vec![
            script_tool_calls(vec![tool_delta(0, "fake_echo", "nope")]),
            script_response(&["none-done"]),
        ],
    );
    let mut runtime = ToolRuntime::new();
    assert!(register_fake_echo(&mut runtime));
    let hidden_calls = Arc::new(AtomicUsize::new(0));
    let hidden_counter = Arc::clone(&hidden_calls);
    runtime.register(
        ToolSpec::new("hidden", JsonValue::Null),
        Arc::new(move |_, _| {
            hidden_counter.fetch_add(1, Ordering::SeqCst);
            Ok(ToolExecution::ok("hidden"))
        }),
    );
    let tools = Arc::new(runtime);
    let marker_hook = Arc::new(InternalMarkerHook {
        seen: AtomicUsize::new(0),
    });
    let observer = SettledObserver::new();
    let ports = ports_with_drivers(
        Arc::clone(&main) as Arc<dyn ModelDriver>,
        Some(Arc::clone(&bg) as Arc<dyn ModelDriver>),
        &clock,
        &ids,
    );
    assert_eq!(ports.background_driver().driver_name(), "bg");
    let kernel = assemble(
        ports,
        KernelHooks {
            tool_hooks: vec![Arc::clone(&tools) as Arc<dyn ToolSource>],
            context_hooks: vec![Arc::clone(&marker_hook) as Arc<dyn ContextHook>],
            lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
            ..KernelHooks::default()
        },
    )
    .unwrap();
    assert_eq!(kernel.hook_host().background_driver().driver_name(), "bg");
    let bot_id = kernel.create_bot(None, None).unwrap();
    let main_thread = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel
        .send(
            &main_thread,
            make_user_item(&*ids, &clock, "main", Delivery::Steer, true),
        )
        .unwrap();
    assert!(observer.wait_count(1, Duration::from_secs(5)));
    assert_eq!(main.inputs().len(), 1);
    assert_eq!(observer.settled()[0].outcome, TurnOutcome::Completed);

    let allow = BTreeSet::from([ToolName::new("fake_echo")]);
    let task = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "tagged".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                tool_policy: ToolPolicy::Allow(allow),
                task_tag: Some(TaskTag::new("internal-tag")),
                ..ForkOptions::default()
            },
        })
        .unwrap();
    let info = kernel.get_thread(&task).unwrap();
    assert_eq!(info.visibility, ThreadVisibility::Internal);
    assert_eq!(info.durability, Durability::Ephemeral);
    let handle = kernel.thread_handle(&task).unwrap();
    assert!(handle.is_internal());
    kernel
        .send(
            &task,
            make_user_item(&*ids, &clock, "run-task", Delivery::Steer, true),
        )
        .unwrap();
    assert!(observer.wait_count(2, Duration::from_secs(5)));
    let settled_task = observer
        .settled()
        .into_iter()
        .find(|item| item.thread_id == task)
        .unwrap();
    assert_eq!(settled_task.outcome, TurnOutcome::Completed);
    assert_eq!(settled_task.task_tag, Some(TaskTag::new("internal-tag")));
    let bg_inputs = bg.inputs();
    assert_eq!(bg_inputs.len(), 2);
    let tool_names: Vec<&str> = bg_inputs[0]
        .tools()
        .iter()
        .map(|tool| tool.name())
        .collect();
    assert_eq!(tool_names, vec!["fake_echo", "hidden"]);
    assert!(
        bg_inputs[0]
            .messages()
            .iter()
            .flat_map(|message| message.content.iter())
            .any(|block| {
                matches!(
                    block,
                    ContentBlock::Special(special)
                        if special.kind == SpecialKind::ToolPermissions
                            && matches!(
                                &special.payload,
                                SpecialPayload::ToolPermissions(payload)
                                    if payload.message.contains("allowed tools: fake_echo")
                                        && payload.message.contains("forbidden tools: hidden")
                            )
                )
            })
    );
    assert_eq!(main.inputs().len(), 1);
    assert_eq!(hidden_calls.load(Ordering::SeqCst), 0);
    assert!(marker_hook.seen.load(Ordering::SeqCst) >= 1);
    let history = kernel
        .thread_history(&bot_id, &task, HistoryQuery::default())
        .unwrap();
    let results: Vec<(String, bool)> = history
        .page
        .messages
        .iter()
        .flat_map(|message| {
            message.content.iter().filter_map(|block| match block {
                ContentBlock::ToolResult {
                    content, is_error, ..
                } => Some((content.clone(), *is_error)),
                _ => None,
            })
        })
        .collect();
    assert!(
        results
            .iter()
            .any(|(text, is_error)| text == "ping" && !is_error)
    );
    assert!(
        results
            .iter()
            .any(|(text, is_error)| text.contains("forbidden") && *is_error)
    );
    assert!(
        results
            .iter()
            .any(|(text, is_error)| text.contains("forbidden") && *is_error)
    );

    // Explicit driver override wins over the background driver.
    let over_task = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "override".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                driver: Some(Arc::clone(&over) as Arc<dyn ModelDriver>),
                task_tag: Some(TaskTag::new("override-tag")),
                hint: Some(HintSpec::new("override-hint")),
                ..ForkOptions::default()
            },
        })
        .unwrap();
    kernel
        .send(
            &over_task,
            make_user_item(&*ids, &clock, "go-override", Delivery::Steer, true),
        )
        .unwrap();
    assert!(observer.wait_count(3, Duration::from_secs(5)));
    assert_eq!(over.inputs().len(), 2);
    assert_eq!(bg.inputs().len(), 2);
    assert_eq!(main.inputs().len(), 1);
    let over_history = kernel
        .thread_history(&bot_id, &over_task, HistoryQuery::default())
        .unwrap();
    assert!(over_history.page.messages.iter().any(|message| {
        message.content.iter().any(|block| {
            matches!(
                block,
                ContentBlock::ToolResult {
                    content,
                    is_error: true,
                    ..
                } if content.contains("unknown tool")
            )
        })
    }));

    // ToolPolicy::None hides all tools and rejects dispatch.
    let none_task = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "none".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                driver: Some(Arc::clone(&bg_none) as Arc<dyn ModelDriver>),
                tool_policy: ToolPolicy::None,
                task_tag: Some(TaskTag::new("none-tag")),
                ..ForkOptions::default()
            },
        })
        .unwrap();
    kernel
        .send(
            &none_task,
            make_user_item(&*ids, &clock, "go-none", Delivery::Steer, true),
        )
        .unwrap();
    assert!(observer.wait_count(4, Duration::from_secs(5)));
    assert_eq!(bg_none.inputs()[0].tools().len(), 2);
    let none_history = kernel
        .thread_history(&bot_id, &none_task, HistoryQuery::default())
        .unwrap();
    assert!(none_history.page.messages.iter().any(|message| {
        message.content.iter().any(|block| {
            matches!(
                block,
                ContentBlock::ToolResult {
                    content,
                    is_error: true,
                    ..
                } if content.contains("forbidden")
            )
        })
    }));
    kernel.shutdown().unwrap();
}

#[test]
fn inv_bot_4_inv_bot_3_inv_pers_9_ephemeral_detached_fork_and_durable_detached_rejected() {
    // INV-BOT-4 / INV-BOT-3 / INV-PERS-9: ephemeral detached ForkFrom works with
    // zero storage rows and survives source deletion; durable detached creation is
    // rejected instead of restoring as an auto-resumed Root.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let kernel = assemble(
        new_ports(
            &db.path,
            mock_driver(vec![]),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        KernelHooks::default(),
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let source = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel.flush_storage().unwrap();
    let baseline = kernel.storage_counts().unwrap();

    let detached = kernel
        .fork_thread(
            source.clone(),
            ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                priority: PriorityPolicy::LowFloor(200),
                hint: Some(HintSpec::new("detached-fork")),
                task_tag: Some(TaskTag::new("detached-tag")),
                ..ForkOptions::default()
            },
        )
        .unwrap();
    let info = kernel.get_thread(&detached).unwrap();
    assert_eq!(info.durability, Durability::Ephemeral);
    assert_eq!(info.ownership, Ownership::BotRootDetached);
    assert_eq!(info.parent_thread_id, None);
    assert_eq!(info.visibility, ThreadVisibility::Internal);
    assert_eq!(info.priority, 200);
    kernel.flush_storage().unwrap();
    assert_eq!(kernel.storage_counts().unwrap(), baseline);

    // Durable detached variants are rejected explicitly.
    assert!(matches!(
        kernel.fork_thread(
            source.clone(),
            ForkOptions {
                durability: Durability::Durable,
                ownership: Ownership::BotRootDetached,
                ..ForkOptions::default()
            },
        ),
        Err(KernelError::Fork(ForkError::InvalidOptions(_)))
    ));
    assert!(matches!(
        kernel.hook_host().spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "bad-fresh".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: Durability::Durable,
                ownership: Ownership::BotRootDetached,
                ..ForkOptions::default()
            },
        }),
        Err(HostError::Invalid(_))
    ));
    assert!(matches!(
        kernel.hook_host().spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "bad-fork".to_owned(),
            origin: TaskOrigin::ForkFrom {
                source: source.clone(),
            },
            options: ForkOptions {
                durability: Durability::Durable,
                ownership: Ownership::BotRootDetached,
                ..ForkOptions::default()
            },
        }),
        Err(HostError::Invalid(_))
    ));
    kernel.flush_storage().unwrap();
    assert_eq!(kernel.storage_counts().unwrap(), baseline);

    // Source deletion leaves detached task alive; Bot deletion cancels/removes it.
    kernel
        .delete_thread(&source, Some("source-gone".to_owned()))
        .unwrap();
    assert_eq!(
        kernel.get_thread(&detached).unwrap().lifecycle,
        LifecycleState::Active
    );
    kernel.flush_storage().unwrap();
    let before_bot_delete = kernel.storage_counts().unwrap();
    kernel.delete_bot(&bot_id, None).unwrap();
    assert!(kernel.get_thread(&detached).is_err());
    kernel.flush_storage().unwrap();
    let after_bot_delete = kernel.storage_counts().unwrap();
    assert_eq!(after_bot_delete.threads, before_bot_delete.threads);
    assert_eq!(after_bot_delete.forks, before_bot_delete.forks);
    assert_eq!(after_bot_delete.messages, before_bot_delete.messages);
    assert_eq!(after_bot_delete.inbox_items, before_bot_delete.inbox_items);
    assert_eq!(
        after_bot_delete.history_segments,
        before_bot_delete.history_segments
    );
    assert!(after_bot_delete.event_log > before_bot_delete.event_log);
    kernel.shutdown().unwrap();
}

#[derive(Clone)]
struct LoggingRuntime {
    name: &'static str,
    log: Arc<Mutex<Vec<String>>>,
    fail_created: bool,
    fail_deleted: bool,
    fail_restore: bool,
    fail_startup: bool,
    wait_busy: bool,
    counts: WorkCounts,
}

impl LoggingRuntime {
    fn new(name: &'static str, log: Arc<Mutex<Vec<String>>>) -> Self {
        Self {
            name,
            log,
            fail_created: false,
            fail_deleted: false,
            fail_restore: false,
            fail_startup: false,
            wait_busy: false,
            counts: WorkCounts::default(),
        }
    }

    fn push(&self, entry: String) {
        self.log.lock().unwrap().push(entry);
    }
}

impl ExtensionRuntime for LoggingRuntime {
    fn name(&self) -> &str {
        self.name
    }

    fn startup(&self, _active_bots: &[BotId]) -> Result<(), ExtError> {
        self.push(format!("startup:{}", self.name));
        if self.fail_startup {
            return Err(ExtError::new("startup failure"));
        }
        Ok(())
    }

    fn restore_thread(&self, ctx: &RestoreCtx) -> Result<(), ExtError> {
        self.push(format!("restore:{}:{}", self.name, ctx.thread_id));
        if self.fail_restore {
            return Err(ExtError::new("restore failure"));
        }
        Ok(())
    }

    fn bot_created(&self, _bot_id: &BotId) -> Result<(), ExtError> {
        self.push(format!("bot_created:{}", self.name));
        if self.fail_created {
            return Err(ExtError::new("bot_created failure"));
        }
        Ok(())
    }

    fn bot_deleted(&self, _bot_id: &BotId) -> Result<(), ExtError> {
        self.push(format!("bot_deleted:{}", self.name));
        if self.fail_deleted {
            return Err(ExtError::new("bot_deleted failure"));
        }
        Ok(())
    }

    fn busy_snapshot(&self) -> BusySnapshot {
        self.push(format!("busy:{}", self.name));
        BusySnapshot::default()
    }

    fn wait_idle(&self, _timeout: Duration) -> IdleStatus {
        self.push(format!("wait:{}", self.name));
        if self.wait_busy {
            IdleStatus::Busy(BusySnapshot {
                pending: 1,
                active: 0,
                retiring: 0,
            })
        } else {
            IdleStatus::Idle
        }
    }

    fn work_counts(&self) -> WorkCounts {
        self.push(format!("work:{}", self.name));
        self.counts
    }

    fn converge_closed_threads(&self, closed_threads: &[ThreadId]) -> Result<(), ExtError> {
        for id in closed_threads {
            self.push(format!("converge:{}:{}", self.name, id));
        }
        Ok(())
    }

    fn shutdown(&self) -> Result<(), ExtError> {
        self.push(format!("shutdown:{}", self.name));
        Ok(())
    }
}

#[test]
fn inv_ker_6_multi_runtime_order_work_counts_converge_and_shutdown() {
    // INV-KER-6: all ExtensionRuntime calls follow registration order; converge
    // runs on close/retire; work_counts feeds metrics; startup/restore order holds.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let log = Arc::new(Mutex::new(Vec::new()));
    let mut r1 = LoggingRuntime::new("a", Arc::clone(&log));
    r1.counts = WorkCounts {
        running_jobs: 2,
        backgrounded_jobs: 1,
    };
    let r2 = LoggingRuntime::new("b", Arc::clone(&log));
    let hooks = KernelHooks {
        extension_runtimes: vec![
            Arc::new(r1) as Arc<dyn ExtensionRuntime>,
            Arc::new(r2) as Arc<dyn ExtensionRuntime>,
        ],
        ..KernelHooks::default()
    };
    let kernel = assemble(
        new_ports(
            &db.path,
            mock_driver(vec![]),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        hooks,
    )
    .unwrap();
    assert_eq!(log.lock().unwrap().as_slice(), ["startup:a", "startup:b"]);
    log.lock().unwrap().clear();
    let bot_id = kernel.create_bot(None, None).unwrap();
    assert_eq!(
        log.lock().unwrap().as_slice(),
        ["bot_created:a", "bot_created:b"]
    );
    log.lock().unwrap().clear();
    let thread_id = kernel.create_thread(&bot_id, None, None).unwrap();
    assert!(log.lock().unwrap().is_empty());
    let metrics = kernel.scheduler_metrics().unwrap();
    assert_eq!(metrics.jobs.running, 2);
    assert_eq!(metrics.jobs.backgrounded, 1);
    assert_eq!(log.lock().unwrap().as_slice(), ["work:a", "work:b"]);
    log.lock().unwrap().clear();
    assert_eq!(
        kernel.wait_for_extension_idle(Duration::from_millis(10)),
        IdleStatus::Idle
    );
    assert_eq!(log.lock().unwrap().as_slice(), ["wait:a", "wait:b"]);
    log.lock().unwrap().clear();
    kernel
        .delete_thread(&thread_id, Some("close".to_owned()))
        .unwrap();
    assert_eq!(
        log.lock().unwrap().as_slice(),
        [
            format!("converge:a:{thread_id}"),
            format!("converge:b:{thread_id}")
        ]
    );
    log.lock().unwrap().clear();
    let task = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "eph".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                task_tag: Some(TaskTag::new("retire-tag")),
                ..ForkOptions::default()
            },
        })
        .unwrap();
    log.lock().unwrap().clear();
    kernel.hook_host().retire_thread(&task).unwrap();
    kernel.hook_host().retire_thread(&task).unwrap();
    assert_eq!(
        log.lock().unwrap().as_slice(),
        [format!("converge:a:{task}"), format!("converge:b:{task}")]
    );
    assert_eq!(kernel.scheduler_metrics().unwrap().threads.ephemeral, 0);
    log.lock().unwrap().clear();
    kernel.shutdown().unwrap();
    assert_eq!(log.lock().unwrap().as_slice(), ["shutdown:a", "shutdown:b"]);
    drop(kernel);

    log.lock().unwrap().clear();
    let hooks2 = KernelHooks {
        extension_runtimes: vec![
            Arc::new(LoggingRuntime::new("a", Arc::clone(&log))) as Arc<dyn ExtensionRuntime>,
            Arc::new(LoggingRuntime::new("b", Arc::clone(&log))) as Arc<dyn ExtensionRuntime>,
        ],
        ..KernelHooks::default()
    };
    let kernel2 = assemble(
        new_ports(
            &db.path,
            mock_driver(vec![]),
            &manual_clock(),
            &deterministic_ids(),
            RuntimeHostConfig::default(),
        ),
        hooks2,
    )
    .unwrap();
    let entries = log.lock().unwrap().clone();
    assert_eq!(
        entries,
        vec![
            format!("restore:a:{thread_id}"),
            format!("restore:b:{thread_id}"),
            "startup:a".to_owned(),
            "startup:b".to_owned(),
        ]
    );
    kernel2.shutdown().unwrap();
}

#[test]
fn inv_ker_6_extension_error_propagation_and_rollback() {
    // INV-KER-6: bot_created failure rolls back earlier runtimes; bot_deleted error
    // still cascades after gating; restore failure shuts down touched runtimes.
    let log = Arc::new(Mutex::new(Vec::new()));
    let fail_created = LoggingRuntime {
        fail_created: true,
        ..LoggingRuntime::new("b", Arc::clone(&log))
    };
    let hooks = KernelHooks {
        extension_runtimes: vec![
            Arc::new(LoggingRuntime::new("a", Arc::clone(&log))) as Arc<dyn ExtensionRuntime>,
            Arc::new(fail_created) as Arc<dyn ExtensionRuntime>,
        ],
        ..KernelHooks::default()
    };
    let clock = manual_clock();
    let ids = deterministic_ids();
    let kernel = assemble(
        new_memory_ports(
            mock_driver(vec![]),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        hooks,
    )
    .unwrap();
    log.lock().unwrap().clear();
    assert!(matches!(
        kernel.create_bot(None, None),
        Err(KernelError::Extension(_))
    ));
    assert_eq!(
        log.lock().unwrap().as_slice(),
        ["bot_created:a", "bot_created:b", "bot_deleted:a"]
    );
    assert!(kernel.list_bots().unwrap().is_empty());
    kernel.shutdown().unwrap();
    drop(kernel);

    let log = Arc::new(Mutex::new(Vec::new()));
    let fail_deleted = LoggingRuntime {
        fail_deleted: true,
        ..LoggingRuntime::new("b", Arc::clone(&log))
    };
    let hooks = KernelHooks {
        extension_runtimes: vec![
            Arc::new(LoggingRuntime::new("a", Arc::clone(&log))) as Arc<dyn ExtensionRuntime>,
            Arc::new(fail_deleted) as Arc<dyn ExtensionRuntime>,
        ],
        ..KernelHooks::default()
    };
    let kernel = assemble(
        new_memory_ports(
            mock_driver(vec![]),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        hooks,
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread_id = kernel.create_thread(&bot_id, None, None).unwrap();
    log.lock().unwrap().clear();
    assert!(matches!(
        kernel.delete_bot(&bot_id, Some("bye".to_owned())),
        Err(KernelError::Extension(_))
    ));
    let entries = log.lock().unwrap().clone();
    let del_a = entries
        .iter()
        .position(|entry| entry == "bot_deleted:a")
        .unwrap();
    let del_b = entries
        .iter()
        .position(|entry| entry == "bot_deleted:b")
        .unwrap();
    let conv_a = entries
        .iter()
        .position(|entry| entry == &format!("converge:a:{thread_id}"))
        .unwrap();
    assert!(del_a < del_b && del_b < conv_a);
    // Gate rejects new work and cascade completed despite the runtime error.
    assert!(matches!(
        kernel.create_thread(&bot_id, None, None),
        Err(KernelError::Conflict(_))
    ));
    let item = make_user_item(&*ids, &clock, "late", Delivery::Steer, true);
    assert!(matches!(
        kernel.send(&thread_id, item),
        Err(KernelError::Conflict(_))
    ));
    kernel.shutdown().unwrap();
    drop(kernel);

    // Restore failure rollback: previous restored runtime is shut down.
    let db = TempDb::new();
    let seed = assemble(
        new_ports(
            &db.path,
            mock_driver(vec![]),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        KernelHooks::default(),
    )
    .unwrap();
    let bot_id = seed.create_bot(None, None).unwrap();
    let thread_id = seed.create_thread(&bot_id, None, None).unwrap();
    seed.shutdown().unwrap();
    drop(seed);
    let log = Arc::new(Mutex::new(Vec::new()));
    let fail_restore = LoggingRuntime {
        fail_restore: true,
        ..LoggingRuntime::new("b", Arc::clone(&log))
    };
    let hooks = KernelHooks {
        extension_runtimes: vec![
            Arc::new(LoggingRuntime::new("a", Arc::clone(&log))) as Arc<dyn ExtensionRuntime>,
            Arc::new(fail_restore) as Arc<dyn ExtensionRuntime>,
        ],
        ..KernelHooks::default()
    };
    let result = assemble(
        new_ports(
            &db.path,
            mock_driver(vec![]),
            &manual_clock(),
            &deterministic_ids(),
            RuntimeHostConfig::default(),
        ),
        hooks,
    );
    assert!(matches!(result, Err(KernelError::Extension(_))));
    let entries = log.lock().unwrap().clone();
    assert!(entries.contains(&format!("restore:a:{thread_id}")));
    assert!(entries.contains(&format!("restore:b:{thread_id}")));
    assert!(entries.contains(&"shutdown:a".to_owned()));
    assert!(!entries.contains(&"shutdown:b".to_owned()));
}

#[test]
fn inv_ker_6_timeout_calls_busy_snapshot_in_registration_order() {
    // INV-KER-6: aggregate timeout consults runtimes in registration order.
    let log = Arc::new(Mutex::new(Vec::new()));
    let busy_a = LoggingRuntime {
        wait_busy: true,
        ..LoggingRuntime::new("a", Arc::clone(&log))
    };
    let busy_b = LoggingRuntime {
        wait_busy: true,
        ..LoggingRuntime::new("b", Arc::clone(&log))
    };
    let hooks = KernelHooks {
        extension_runtimes: vec![
            Arc::new(busy_a) as Arc<dyn ExtensionRuntime>,
            Arc::new(busy_b) as Arc<dyn ExtensionRuntime>,
        ],
        ..KernelHooks::default()
    };
    let clock = manual_clock();
    let ids = deterministic_ids();
    let kernel = assemble(
        new_memory_ports(
            mock_driver(vec![]),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        hooks,
    )
    .unwrap();
    log.lock().unwrap().clear();
    assert_eq!(
        kernel.wait_for_extension_idle(Duration::from_millis(5)),
        IdleStatus::Timeout
    );
    let entries = log.lock().unwrap().clone();
    let busy: Vec<String> = entries
        .iter()
        .filter(|entry| entry.starts_with("busy:"))
        .cloned()
        .collect();
    assert_eq!(busy, vec!["busy:a".to_owned(), "busy:b".to_owned()]);
    let waits: Vec<String> = entries
        .iter()
        .filter(|entry| entry.starts_with("wait:"))
        .cloned()
        .collect();
    assert!(waits.len() >= 2);
    assert_eq!(waits[0], "wait:a");
    assert_eq!(waits[1], "wait:b");
    kernel.shutdown().unwrap();
}

struct FakeWorkState {
    pending: usize,
    active: usize,
    retiring: usize,
    permits: usize,
    parked: usize,
    shutdown: bool,
}

struct FakeWorkRuntime {
    state: Mutex<FakeWorkState>,
    cv: Condvar,
    wait_entered: AtomicUsize,
    join: Mutex<Option<JoinHandle<()>>>,
}

impl FakeWorkRuntime {
    fn new() -> Arc<Self> {
        let runtime = Arc::new(Self {
            state: Mutex::new(FakeWorkState {
                pending: 0,
                active: 0,
                retiring: 0,
                permits: 0,
                parked: 0,
                shutdown: false,
            }),
            cv: Condvar::new(),
            wait_entered: AtomicUsize::new(0),
            join: Mutex::new(None),
        });
        let weak = Arc::downgrade(&runtime);
        let handle = std::thread::spawn(move || {
            loop {
                let Some(runtime) = weak.upgrade() else {
                    return;
                };
                let mut state = runtime.state.lock().unwrap();
                loop {
                    if state.shutdown {
                        return;
                    }
                    if state.pending > 0 && state.permits > 0 {
                        state.pending -= 1;
                        state.permits -= 1;
                        state.active += 1;
                        runtime.cv.notify_all();
                        break;
                    }
                    state = runtime.cv.wait(state).unwrap();
                }
                // Active phase then retire cleanup, all under the same lock/cv.
                state.active -= 1;
                state.retiring += 1;
                runtime.cv.notify_all();
                state.retiring -= 1;
                runtime.cv.notify_all();
            }
        });
        *runtime.join.lock().unwrap() = Some(handle);
        runtime
    }

    fn submit(&self) {
        let mut state = self.state.lock().unwrap();
        state.pending += 1;
        self.cv.notify_all();
    }

    fn release_one(&self) {
        let mut state = self.state.lock().unwrap();
        state.permits += 1;
        self.cv.notify_all();
    }

    fn set_parked(&self, count: usize) {
        let mut state = self.state.lock().unwrap();
        state.parked = count;
        self.cv.notify_all();
    }

    fn wait_entered(&self) -> usize {
        self.wait_entered.load(Ordering::SeqCst)
    }

    fn busy(&self) -> BusySnapshot {
        let state = self.state.lock().unwrap();
        BusySnapshot {
            pending: state.pending,
            active: state.active,
            retiring: state.retiring,
        }
    }
}

impl ExtensionRuntime for FakeWorkRuntime {
    fn name(&self) -> &str {
        "fake-work"
    }

    fn busy_snapshot(&self) -> BusySnapshot {
        self.busy()
    }

    fn wait_idle(&self, timeout: Duration) -> IdleStatus {
        self.wait_entered.fetch_add(1, Ordering::SeqCst);
        let deadline = Instant::now() + timeout;
        let mut state = self.state.lock().unwrap();
        loop {
            if state.shutdown {
                return IdleStatus::ShuttingDown;
            }
            if state.pending + state.active + state.retiring == 0 {
                if state.parked > 0 {
                    return IdleStatus::ParkedRemain {
                        count: state.parked,
                    };
                }
                return IdleStatus::Idle;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return IdleStatus::Busy(BusySnapshot {
                    pending: state.pending,
                    active: state.active,
                    retiring: state.retiring,
                });
            }
            let (next, _) = self.cv.wait_timeout(state, remaining).unwrap();
            state = next;
        }
    }

    fn shutdown(&self) -> Result<(), ExtError> {
        {
            let mut state = self.state.lock().unwrap();
            state.shutdown = true;
            self.cv.notify_all();
        }
        if let Some(handle) = self.join.lock().unwrap().take() {
            let _ = handle.join();
        }
        Ok(())
    }
}

impl Drop for FakeWorkRuntime {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

#[test]
fn inv_ker_6_idle_single_lock_cv_race_timeout_parked_shutdown() {
    // INV-KER-6: honest busy covers ingress->active->retire, wait has no lost
    // wake, timeout and parked status are distinct, and shutdown reports ShuttingDown.
    let clock = manual_clock();
    let ids = deterministic_ids();
    let runtime = FakeWorkRuntime::new();
    let hooks = KernelHooks {
        extension_runtimes: vec![Arc::clone(&runtime) as Arc<dyn ExtensionRuntime>],
        ..KernelHooks::default()
    };
    let kernel = Arc::new(
        assemble(
            new_memory_ports(
                mock_driver(vec![]),
                &clock,
                &ids,
                RuntimeHostConfig::default(),
            ),
            hooks,
        )
        .unwrap(),
    );
    assert_eq!(
        kernel.wait_for_extension_idle(Duration::from_millis(10)),
        IdleStatus::Idle
    );

    // Ingress counts busy synchronously before asynchronous dispatch completion.
    for iteration in 1..=8usize {
        runtime.submit();
        assert_eq!(runtime.busy().pending, 1);
        let waiter_kernel = Arc::clone(&kernel);
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let waiter = std::thread::spawn(move || {
            let status = waiter_kernel.wait_for_extension_idle(Duration::from_secs(2));
            let _ = tx.send(status);
        });
        assert!(wait_until(Duration::from_secs(2), || {
            runtime.wait_entered() >= iteration
        }));
        assert!(rx.recv_timeout(Duration::from_millis(20)).is_err());
        runtime.release_one();
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(2)).expect("idle wake"),
            IdleStatus::Idle
        );
        waiter.join().unwrap();
        assert_eq!(runtime.busy(), BusySnapshot::default());
    }

    // Timeout while busy remains distinct from parked and idle.
    runtime.submit();
    let started = Instant::now();
    assert_eq!(
        kernel.wait_for_extension_idle(Duration::from_millis(25)),
        IdleStatus::Timeout
    );
    assert!(started.elapsed() >= Duration::from_millis(15));
    // Earlier wait calls executed busy_snapshot on timeout candidates; ensure it is
    // still callable and reports pending work.
    assert_eq!(runtime.busy().pending, 1);
    runtime.release_one();
    assert_eq!(
        kernel.wait_for_extension_idle(Duration::from_secs(2)),
        IdleStatus::Idle
    );

    // Parked work alone returns ParkedRemain without treating it as live busy.
    runtime.set_parked(3);
    let started = Instant::now();
    assert_eq!(
        kernel.wait_for_extension_idle(Duration::from_millis(500)),
        IdleStatus::ParkedRemain { count: 3 }
    );
    assert!(started.elapsed() < Duration::from_millis(200));
    runtime.set_parked(0);

    // Shutdown wakes a concurrent waiter with ShuttingDown; later waits also do.
    runtime.submit();
    let waiter_kernel = Arc::clone(&kernel);
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let waiter = std::thread::spawn(move || {
        let status = waiter_kernel.wait_for_extension_idle(Duration::from_secs(5));
        let _ = tx.send(status);
    });
    let entered = runtime.wait_entered();
    assert!(wait_until(Duration::from_secs(2), || {
        runtime.wait_entered() > entered
    }));
    kernel.shutdown().unwrap();
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(2))
            .expect("shutdown wake"),
        IdleStatus::ShuttingDown
    );
    waiter.join().unwrap();
    assert_eq!(
        kernel.wait_for_extension_idle(Duration::from_millis(10)),
        IdleStatus::ShuttingDown
    );
    assert!(matches!(
        kernel.scheduler_metrics(),
        Err(KernelError::ShuttingDown)
    ));
    kernel.shutdown().expect("idempotent shutdown");
}
