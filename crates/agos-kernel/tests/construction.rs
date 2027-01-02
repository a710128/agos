#![allow(missing_docs)]
mod support;

use agos_domain::{BotId, Delivery, HistoryQuery, ThreadId};
use agos_kernel::*;
use agos_model::{ModelDriver, ModelError, ModelEvent, ModelInput, ModelStream, SystemSection};
use agos_thread::*;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use support::*;

struct PortsOnlyExtension {
    hook_host: Arc<dyn HookHost>,
    history: HistoryPort,
    fork_factory: ForkFactory,
    background: Arc<dyn ModelDriver>,
}

fn build_extension_from_ports_only(ports: &KernelPorts) -> PortsOnlyExtension {
    PortsOnlyExtension {
        hook_host: ports.hook_host(),
        history: ports.history_port(),
        fork_factory: ports.fork_factory(),
        background: ports.background_driver(),
    }
}

struct LoggingRuntime {
    name: &'static str,
    log: Arc<Mutex<Vec<String>>>,
}

impl ExtensionRuntime for LoggingRuntime {
    fn name(&self) -> &str {
        self.name
    }

    fn startup(&self, _active_bots: &[BotId]) -> Result<(), ExtError> {
        self.log
            .lock()
            .unwrap()
            .push(format!("startup:{}", self.name));
        Ok(())
    }

    fn restore_thread(&self, ctx: &RestoreCtx) -> Result<(), ExtError> {
        self.log
            .lock()
            .unwrap()
            .push(format!("restore:{}:{}", self.name, ctx.thread_id));
        Ok(())
    }

    fn bot_created(&self, _bot_id: &BotId) -> Result<(), ExtError> {
        self.log
            .lock()
            .unwrap()
            .push(format!("bot_created:{}", self.name));
        Ok(())
    }

    fn bot_deleted(&self, _bot_id: &BotId) -> Result<(), ExtError> {
        self.log
            .lock()
            .unwrap()
            .push(format!("bot_deleted:{}", self.name));
        Ok(())
    }

    fn converge_closed_threads(&self, closed_threads: &[ThreadId]) -> Result<(), ExtError> {
        for id in closed_threads {
            self.log
                .lock()
                .unwrap()
                .push(format!("converge:{}:{}", self.name, id));
        }
        Ok(())
    }

    fn shutdown(&self) -> Result<(), ExtError> {
        self.log
            .lock()
            .unwrap()
            .push(format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct FailingStartup {
    log: Arc<Mutex<Vec<String>>>,
}

impl ExtensionRuntime for FailingStartup {
    fn name(&self) -> &str {
        "failing"
    }

    fn startup(&self, _active_bots: &[BotId]) -> Result<(), ExtError> {
        self.log.lock().unwrap().push("startup:failing".to_owned());
        Err(ExtError::new("startup boom"))
    }

    fn shutdown(&self) -> Result<(), ExtError> {
        self.log.lock().unwrap().push("shutdown:failing".to_owned());
        Ok(())
    }
}

#[test]
fn inv_ker_2_two_phase_extension_constructed_only_from_ports() {
    // INV-KER-1: kernel normal deps stay L0+bot; extensions receive only ports.
    // INV-KER-2: extension construction only depends on ports/Arc<dyn HookHost>.
    let clock = manual_clock();
    let ids = deterministic_ids();
    let driver = mock_driver(vec![script_response(&["ok"])]);
    let ports = new_memory_ports(
        Arc::clone(&driver),
        &clock,
        &ids,
        RuntimeHostConfig::default(),
    );
    let extension = build_extension_from_ports_only(&ports);
    assert_eq!(extension.background.driver_name(), "mock");
    let kernel = Kernel::assemble(ports, KernelHooks::default()).unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread_id = kernel.create_thread(&bot_id, None, None).unwrap();
    // The extension's hook host works after assembly without touching a Kernel facade.
    let task_id = extension
        .hook_host
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "eph".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                ..ForkOptions::default()
            },
        })
        .unwrap();
    let snapshot = extension
        .history
        .thread_history(&bot_id, &thread_id, HistoryQuery::default())
        .unwrap();
    assert!(snapshot.page.messages.is_empty());
    let forked = extension
        .fork_factory
        .fork_thread(thread_id.clone(), ForkOptions::default())
        .unwrap();
    assert_ne!(forked, thread_id);
    extension.hook_host.retire_thread(&task_id).unwrap();
    kernel.shutdown().unwrap();
}

#[test]
fn inv_ker_2_assemble_failure_is_explicit_and_does_not_partially_start() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let hooks = KernelHooks {
        extension_runtimes: vec![
            Arc::new(LoggingRuntime {
                name: "first",
                log: Arc::clone(&log),
            }) as Arc<dyn ExtensionRuntime>,
            Arc::new(FailingStartup {
                log: Arc::clone(&log),
            }) as Arc<dyn ExtensionRuntime>,
        ],
        ..KernelHooks::default()
    };
    let clock = manual_clock();
    let ids = deterministic_ids();
    let result = Kernel::assemble(
        new_memory_ports(
            mock_driver(vec![]),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        hooks,
    );
    let error = match result {
        Ok(_) => panic!("assemble must fail when extension startup fails"),
        Err(error) => error,
    };
    assert!(matches!(error, KernelError::Extension(_)));
    let entries = log.lock().unwrap().clone();
    assert_eq!(
        entries,
        vec![
            "startup:first".to_owned(),
            "startup:failing".to_owned(),
            "shutdown:first".to_owned(),
        ]
    );
}

fn static_section_hook(
    marker: &'static str,
    content: &'static str,
    log: Arc<Mutex<Vec<String>>>,
) -> Arc<dyn ContextHook> {
    struct Hook {
        marker: &'static str,
        content: &'static str,
        log: Arc<Mutex<Vec<String>>>,
    }
    impl ContextHook for Hook {
        fn special_proposals(
            &self,
            _ctx: &WakeCtx,
            boundary: SpecialBoundary,
        ) -> Vec<SpecialBlockProposal> {
            if boundary == SpecialBoundary::FirstModelRequest {
                self.log
                    .lock()
                    .unwrap()
                    .push(format!("proposals:{}", self.marker));
            }
            Vec::new()
        }
        fn system_sections(&self, _ctx: &WakeCtx) -> Vec<SystemSection> {
            self.log
                .lock()
                .unwrap()
                .push(format!("sections:{}", self.marker));
            vec![SystemSection::new(
                agos_model::Provenance::System,
                self.marker,
                self.content,
            )]
        }
    }
    Arc::new(Hook {
        marker,
        content,
        log,
    }) as Arc<dyn ContextHook>
}

#[test]
fn inv_ker_3_inv_mod_1_kernel_forwards_static_system_hooks_in_registration_order() {
    // INV-KER-3 / INV-MOD-1: kernel forwards context hooks in registration
    // order without reordering; thread collects their static system sections
    // in that same order into the model input.
    struct CaptureDriver {
        inputs: Arc<Mutex<Vec<ModelInput>>>,
    }
    impl ModelDriver for CaptureDriver {
        fn driver_name(&self) -> &str {
            "capture"
        }
        fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
            self.inputs.lock().unwrap().push(input);
            let events = std::collections::VecDeque::from([
                ModelEvent::TextDelta {
                    delta: "ok".to_owned(),
                },
                ModelEvent::Completed {
                    finish_reason: agos_model::FinishReason::Stop,
                    usage: None,
                },
            ]);
            Ok(Box::new(CaptureStream { events }))
        }
    }
    struct CaptureStream {
        events: std::collections::VecDeque<ModelEvent>,
    }
    impl ModelStream for CaptureStream {
        fn next_event(&mut self) -> Option<ModelEvent> {
            self.events.pop_front()
        }
    }
    let clock = manual_clock();
    let ids = deterministic_ids();
    let log = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::new(Mutex::new(Vec::new()));
    let driver = Arc::new(CaptureDriver {
        inputs: Arc::clone(&captured),
    }) as Arc<dyn ModelDriver>;
    let hooks = KernelHooks {
        context_hooks: vec![
            static_section_hook("<first>", "first", Arc::clone(&log)),
            static_section_hook("<second>", "second", Arc::clone(&log)),
        ],
        ..KernelHooks::default()
    };
    let kernel = assemble(
        new_memory_ports(driver, &clock, &ids, RuntimeHostConfig::default()),
        hooks,
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread_id = kernel.create_thread(&bot_id, None, None).unwrap();
    let item = make_user_item(&*ids, &clock, "hello", Delivery::Steer, true);
    kernel.send(&thread_id, item).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel
            .thread_handle(&thread_id)
            .unwrap()
            .logical_messages()
            .len()
            == 2
    }));
    let log = log.lock().unwrap().clone();
    assert_eq!(
        log,
        vec![
            "proposals:<first>".to_owned(),
            "proposals:<second>".to_owned(),
            "sections:<first>".to_owned(),
            "sections:<second>".to_owned(),
        ]
    );
    let inputs = captured.lock().unwrap();
    assert_eq!(inputs.len(), 1);
    let markers: Vec<&str> = inputs[0]
        .system_sections()
        .iter()
        .map(|section| section.marker.as_str())
        .collect();
    assert_eq!(markers, vec!["<first>", "<second>"]);
    assert_eq!(inputs[0].system_sections()[0].content, "first");
    assert_eq!(inputs[0].system_sections()[1].content, "second");
    kernel.shutdown().unwrap();
}

#[test]
fn inv_ker_2_inv_ker_3_construction_order_regression_restore_and_lifecycle() {
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let log = Arc::new(Mutex::new(Vec::new()));
    let hooks = KernelHooks {
        extension_runtimes: vec![
            Arc::new(LoggingRuntime {
                name: "tools",
                log: Arc::clone(&log),
            }) as Arc<dyn ExtensionRuntime>,
            Arc::new(LoggingRuntime {
                name: "ext2",
                log: Arc::clone(&log),
            }) as Arc<dyn ExtensionRuntime>,
        ],
        ..KernelHooks::default()
    };
    let kernel = assemble(
        new_ports(
            &db.path,
            mock_driver(vec![script_response(&["hi"])]),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        hooks,
    )
    .unwrap();
    assert_eq!(
        log.lock().unwrap().as_slice(),
        ["startup:tools", "startup:ext2"]
    );
    log.lock().unwrap().clear();
    let bot_id = kernel.create_bot(None, None).unwrap();
    assert_eq!(
        log.lock().unwrap().as_slice(),
        ["bot_created:tools", "bot_created:ext2"]
    );
    let thread_id = kernel.create_thread(&bot_id, None, None).unwrap();
    let item = make_user_item(&*ids, &clock, "order", Delivery::Steer, true);
    kernel.send(&thread_id, item).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel
            .thread_handle(&thread_id)
            .unwrap()
            .logical_messages()
            .len()
            == 2
    }));
    kernel.flush_storage().unwrap();
    log.lock().unwrap().clear();
    kernel.shutdown().unwrap();
    assert_eq!(
        log.lock().unwrap().as_slice(),
        ["shutdown:tools", "shutdown:ext2"]
    );
    drop(kernel);

    log.lock().unwrap().clear();
    let hooks2 = KernelHooks {
        extension_runtimes: vec![
            Arc::new(LoggingRuntime {
                name: "tools",
                log: Arc::clone(&log),
            }) as Arc<dyn ExtensionRuntime>,
            Arc::new(LoggingRuntime {
                name: "ext2",
                log: Arc::clone(&log),
            }) as Arc<dyn ExtensionRuntime>,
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
            format!("restore:tools:{thread_id}"),
            format!("restore:ext2:{thread_id}"),
            "startup:tools".to_owned(),
            "startup:ext2".to_owned(),
        ]
    );
    log.lock().unwrap().clear();
    kernel2.delete_bot(&bot_id, None).unwrap();
    let entries = log.lock().unwrap().clone();
    let bot_deleted_tools = entries
        .iter()
        .position(|entry| entry == "bot_deleted:tools")
        .unwrap();
    let bot_deleted_memory = entries
        .iter()
        .position(|entry| entry == "bot_deleted:ext2")
        .unwrap();
    assert!(bot_deleted_tools < bot_deleted_memory);
    kernel2.shutdown().unwrap();
}

struct IdleRuntime {
    busy: Arc<(Mutex<bool>, std::sync::Condvar)>,
    snapshot: BusySnapshot,
    work: WorkCounts,
}

impl ExtensionRuntime for IdleRuntime {
    fn busy_snapshot(&self) -> BusySnapshot {
        let busy = *self.busy.0.lock().unwrap();
        if busy {
            self.snapshot
        } else {
            BusySnapshot::default()
        }
    }

    fn wait_idle(&self, timeout: Duration) -> IdleStatus {
        let mut guard = self.busy.0.lock().unwrap();
        if !*guard {
            return IdleStatus::Idle;
        }
        let deadline = Instant::now() + timeout;
        while *guard {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return IdleStatus::Busy(self.snapshot);
            }
            let (next, _) = self.busy.1.wait_timeout(guard, remaining).unwrap();
            guard = next;
        }
        IdleStatus::Idle
    }

    fn work_counts(&self) -> WorkCounts {
        self.work
    }

    fn shutdown(&self) -> Result<(), ExtError> {
        Ok(())
    }
}

#[test]
fn inv_ker_6_extension_idle_aggregates_without_extra_tracking() {
    // INV-KER-6: idle aggregates every ExtensionRuntime without a second tracking set.
    let clock = manual_clock();
    let ids = deterministic_ids();
    // No extensions => immediate Idle.
    let kernel = assemble(
        new_memory_ports(
            mock_driver(vec![]),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        KernelHooks::default(),
    )
    .unwrap();
    let start = Instant::now();
    assert_eq!(
        kernel.wait_for_extension_idle(Duration::from_millis(500)),
        IdleStatus::Idle
    );
    assert!(start.elapsed() < Duration::from_millis(200));
    kernel.shutdown().unwrap();

    let busy1 = Arc::new((Mutex::new(true), std::sync::Condvar::new()));
    let busy2 = Arc::new((Mutex::new(true), std::sync::Condvar::new()));
    let hooks = KernelHooks {
        extension_runtimes: vec![
            Arc::new(IdleRuntime {
                busy: Arc::clone(&busy1),
                snapshot: BusySnapshot {
                    pending: 1,
                    active: 2,
                    retiring: 0,
                },
                work: WorkCounts {
                    running_jobs: 2,
                    backgrounded_jobs: 1,
                },
            }) as Arc<dyn ExtensionRuntime>,
            Arc::new(IdleRuntime {
                busy: Arc::clone(&busy2),
                snapshot: BusySnapshot {
                    pending: 3,
                    active: 0,
                    retiring: 1,
                },
                work: WorkCounts {
                    running_jobs: 1,
                    backgrounded_jobs: 2,
                },
            }) as Arc<dyn ExtensionRuntime>,
        ],
        ..KernelHooks::default()
    };
    let kernel2 = assemble(
        new_memory_ports(
            mock_driver(vec![]),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        hooks,
    )
    .unwrap();
    assert_eq!(
        kernel2.wait_for_extension_idle(Duration::from_millis(10)),
        IdleStatus::Timeout
    );
    // Release first, second still busy => Timeout; release both => Idle.
    *busy1.0.lock().unwrap() = false;
    busy1.1.notify_all();
    assert_eq!(
        kernel2.wait_for_extension_idle(Duration::from_millis(10)),
        IdleStatus::Timeout
    );
    let releaser = {
        let busy2 = Arc::clone(&busy2);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(5));
            *busy2.0.lock().unwrap() = false;
            busy2.1.notify_all();
        })
    };
    assert_eq!(
        kernel2.wait_for_extension_idle(Duration::from_secs(1)),
        IdleStatus::Idle
    );
    releaser.join().unwrap();
    let metrics = kernel2.scheduler_metrics().unwrap();
    assert_eq!(metrics.jobs.running, 3);
    assert_eq!(metrics.jobs.backgrounded, 3);
    kernel2.shutdown().unwrap();
}
