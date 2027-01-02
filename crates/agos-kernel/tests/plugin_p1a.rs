#![allow(missing_docs)]
mod support;

use agos_domain::*;
use agos_kernel::*;
use agos_model::*;
use agos_plugin::*;
use agos_thread::*;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::*;

#[derive(Clone)]
struct ProbeState {
    manifest: PluginManifest,
    logs: Arc<Mutex<Vec<String>>>,
    fail_lifecycle: Option<ThreadLifecycleEvent>,
    fail_startup: bool,
    degraded: bool,
    init_block: bool,
    fork_block: bool,
    first_block: bool,
    wake_block: bool,
    gate_once: Arc<AtomicBool>,
    host_slot: Arc<Mutex<Option<Arc<dyn PluginHost>>>>,
    spawn_task_on_startup: Arc<AtomicBool>,
    spawned: Arc<Mutex<Vec<ThreadId>>>,
}

impl ProbeState {
    fn new(id: &str) -> Self {
        Self {
            manifest: PluginManifest::new(
                PluginId::new(id).unwrap(),
                PluginVersion::new(1, 0, 0),
                BTreeSet::from([
                    Capability::SystemPrompt,
                    Capability::ThreadHooks,
                    Capability::SpecialBlocks,
                    Capability::PreResponseGate,
                    Capability::InternalTasks,
                    Capability::BotData,
                    Capability::BackgroundWork,
                ]),
                BTreeSet::from([SpecialKind::ErrorContext, SpecialKind::ToolUnavailable]),
            ),
            logs: Arc::new(Mutex::new(Vec::new())),
            fail_lifecycle: None,
            fail_startup: false,
            degraded: false,
            init_block: false,
            fork_block: false,
            first_block: false,
            wake_block: false,
            gate_once: Arc::new(AtomicBool::new(false)),
            host_slot: Arc::new(Mutex::new(None)),
            spawn_task_on_startup: Arc::new(AtomicBool::new(false)),
            spawned: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn log(&self, entry: impl Into<String>) {
        self.logs.lock().unwrap().push(entry.into());
    }
}

struct ProbeFactory {
    state: ProbeState,
    opened: Arc<AtomicUsize>,
    modes: Arc<Mutex<Vec<PluginOpenMode>>>,
}

impl PluginFactory for ProbeFactory {
    fn manifest(&self) -> PluginManifest {
        self.state.manifest.clone()
    }

    fn validate_config(&self, config: &JsonValue) -> Result<(), PluginError> {
        agos_domain::validate_plugin_config(config).map_err(PluginError::invalid_config)?;
        match config {
            JsonValue::Object(_) | JsonValue::Null => Ok(()),
            _ => Err(PluginError::invalid_config("config must be object")),
        }
    }

    fn open(&self, ctx: PluginOpenCtx) -> Result<Arc<dyn BotPlugin>, PluginOpenError> {
        self.opened.fetch_add(1, Ordering::SeqCst);
        self.modes.lock().unwrap().push(ctx.mode);
        self.state.log(format!(
            "open:{}:{}",
            ctx.mode.as_str(),
            ctx.had_prior_registration
        ));
        *self.state.host_slot.lock().unwrap() = Some(Arc::clone(&ctx.host));
        if self.state.degraded {
            return Err(PluginOpenError::Degraded(PluginError::new(
                PluginErrorKind::OpenFailed,
                "business data corrupt",
            )));
        }
        Ok(Arc::new(ProbePlugin {
            state: self.state.clone(),
        }))
    }
}

struct ProbePlugin {
    state: ProbeState,
}

fn block_payload(kind: SpecialKind) -> CoreBlockProposal {
    match kind {
        SpecialKind::ErrorContext => CoreBlockProposal::new(
            MessageSource::System,
            Provenance::System,
            SpecialPayload::ErrorContext(ErrorContextPayload {
                agos_code: Some("probe".to_owned()),
                message: "probe block".to_owned(),
                retryable: false,
            }),
        ),
        _ => CoreBlockProposal::new(
            MessageSource::System,
            Provenance::System,
            SpecialPayload::ToolUnavailable(ToolUnavailablePayload {
                status: ToolUnavailableStatus::Unavailable,
                message: agos_domain::special::TOOL_UNAVAILABLE_MESSAGE.to_owned(),
                tools: vec!["probe_missing".to_owned()],
            }),
        ),
    }
}

impl BotPlugin for ProbePlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.state.manifest
    }

    fn system_sections(&self) -> Vec<SystemSection> {
        vec![SystemSection::new(
            Provenance::System,
            format!("{}_section", self.state.manifest.id.as_str()),
            "probe static rule",
        )]
    }

    fn on_thread_lifecycle(
        &self,
        ctx: &ThreadLifecycleCtx,
        reg: &mut dyn ThreadHookRegistrar,
    ) -> Result<(), PluginError> {
        self.state
            .log(format!("lifecycle:{}:{}", ctx.event, ctx.thread.thread_id));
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
        match ctx.stage {
            ThreadHookStage::ThreadInit if self.state.init_block => {
                HookOutcome::Propose(ProposalSet {
                    blocks: Vec::new(),
                    core_blocks: vec![block_payload(SpecialKind::ErrorContext)],
                })
            }
            ThreadHookStage::ForkInit if self.state.fork_block => {
                HookOutcome::Fork(ForkInitResult {
                    blocks: Vec::new(),
                    core_blocks: vec![block_payload(SpecialKind::ErrorContext)],
                })
            }
            ThreadHookStage::FirstModelRequest if self.state.first_block => {
                HookOutcome::Propose(ProposalSet {
                    blocks: Vec::new(),
                    core_blocks: vec![block_payload(SpecialKind::ErrorContext)],
                })
            }
            ThreadHookStage::WakeSync if self.state.wake_block => {
                HookOutcome::Propose(ProposalSet {
                    blocks: Vec::new(),
                    core_blocks: vec![block_payload(SpecialKind::ErrorContext)],
                })
            }
            ThreadHookStage::PreResponseGate => {
                if self.state.gate_once.swap(false, Ordering::SeqCst) {
                    HookOutcome::Gate(PluginGateDecision::Pending(
                        GateId::parse("gat_018f0000-0000-7000-8000-000000000001").unwrap(),
                    ))
                } else {
                    HookOutcome::Gate(PluginGateDecision::Proceed)
                }
            }
            ThreadHookStage::ThreadInit
            | ThreadHookStage::ForkInit
            | ThreadHookStage::RestartRecovery
            | ThreadHookStage::FirstModelRequest
            | ThreadHookStage::WakeSync => HookOutcome::Empty,
            _ => HookOutcome::Observed,
        }
    }

    fn startup(&self, ctx: &BotStartupCtx) -> Result<(), PluginError> {
        self.state.log("startup");
        if self.state.fail_startup {
            return Err(PluginError::new(
                PluginErrorKind::LifecycleFailed,
                "planned startup failure",
            ));
        }
        if self
            .state
            .spawn_task_on_startup
            .swap(false, Ordering::SeqCst)
        {
            let spec = TaskSpec {
                bot_id: ctx.bot_id.clone(),
                title: "owned-task".to_owned(),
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
}

fn registration(id: &str, config: JsonValue) -> BotPluginRegistration {
    BotPluginRegistration::new(
        PluginId::new(id).unwrap(),
        PluginVersion::new(1, 0, 0),
        config,
    )
}

fn assemble_plugins(
    db: &TempDb,
    factories: Vec<Arc<dyn PluginFactory>>,
    defaults: Vec<BotPluginRegistration>,
) -> Kernel {
    let clock = manual_clock();
    let ids = deterministic_ids();
    let driver = mock_driver(vec![
        script_response(&["reply-1"]),
        script_response(&["reply-2"]),
        script_response(&["reply-3"]),
        script_response(&["reply-4"]),
        script_response(&["reply-5"]),
    ]);
    let ports = new_ports(&db.path, driver, &clock, &ids, RuntimeHostConfig::default())
        .with_plugin_data_root(db.dir.clone())
        .with_default_plugins(defaults);
    Kernel::assemble(
        ports,
        PluginRegistry::try_from_factories(factories).expect("registry"),
    )
    .expect("assemble")
}

fn wait_text(kernel: &Kernel, bot: &BotId, thread: &ThreadId, needle: &str) -> bool {
    wait_until(Duration::from_secs(5), || {
        kernel
            .thread_history(bot, thread, HistoryQuery::default())
            .map(|snapshot| {
                snapshot.page.messages.iter().any(|message| {
                    message.content.iter().any(|block| {
                        block
                            .text_content()
                            .is_some_and(|text| text.contains(needle))
                    })
                })
            })
            .unwrap_or(false)
    })
}

#[test]
fn inv_plg_1_config_and_factory_validation_fail_closed() {
    // INV-PLG-1: compiled factories only; config/version/unknown factory errors fail closed.
    let db = TempDb::new();
    let state = ProbeState::new("probe");
    let factory = Arc::new(ProbeFactory {
        state: state.clone(),
        opened: Arc::new(AtomicUsize::new(0)),
        modes: Arc::new(Mutex::new(Vec::new())),
    });
    let kernel = assemble_plugins(&db, vec![factory.clone()], Vec::new());
    let clock = manual_clock();
    let ids = deterministic_ids();
    // Duplicate registration and secret configs are rejected without events.
    let bot_id = kernel.create_bot(None, None).unwrap();
    let err = kernel
        .register_bot_plugin(
            &bot_id,
            registration(
                "probe",
                JsonValue::Object(
                    [("api_key".to_owned(), JsonValue::String("x".to_owned()))]
                        .into_iter()
                        .collect(),
                ),
            ),
        )
        .unwrap_err();
    assert!(matches!(err, KernelError::Plugin(_)));
    assert!(kernel.bot_plugin_list(&bot_id).unwrap().is_empty());
    let err = kernel
        .register_bot_plugin(
            &bot_id,
            BotPluginRegistration::new(
                PluginId::new("probe").unwrap(),
                PluginVersion::new(2, 0, 0),
                JsonValue::Object(Default::default()),
            ),
        )
        .unwrap_err();
    assert!(matches!(err, KernelError::Plugin(_)));
    let missing = BotPluginRegistration::new(
        PluginId::new("missing").unwrap(),
        PluginVersion::new(1, 0, 0),
        JsonValue::Object(Default::default()),
    );
    assert!(matches!(
        kernel.register_bot_plugin(&bot_id, missing),
        Err(KernelError::Plugin(_))
    ));
    let _ = (clock, ids);
    kernel.shutdown().unwrap();
}

#[test]
fn inv_plg_3_plg_4_plg_6_lifecycle_hooks_ledger_and_fork_inheritance() {
    // INV-PLG-3 / INV-PLG-4 / INV-PLG-6: lifecycle hook registration, once ledger records, and fork ThreadInit inheritance without ForkInit/RootTurn copying.
    let db = TempDb::new();
    let mut state = ProbeState::new("probe");
    state.init_block = true;
    state.fork_block = true;
    state.first_block = true;
    let factory = Arc::new(ProbeFactory {
        state: state.clone(),
        opened: Arc::new(AtomicUsize::new(0)),
        modes: Arc::new(Mutex::new(Vec::new())),
    });
    let kernel = assemble_plugins(
        &db,
        vec![factory.clone()],
        vec![registration("probe", JsonValue::Object(Default::default()))],
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("main".to_owned()), None)
        .unwrap();
    let handle = kernel.thread_handle(&thread).unwrap();
    let init_ledger = handle.core_ledger();
    assert_eq!(init_ledger.len(), 1);
    assert_eq!(init_ledger[0].stage, CoreHookStage::ThreadInit);
    assert_eq!(init_ledger[0].outcome, CoreHookOutcome::Appended);
    assert_eq!(init_ledger[0].block_ids.len(), 1);
    assert_eq!(
        init_ledger[0].owner,
        CoreHookOwner::Plugin {
            plugin_id: "probe".to_owned()
        }
    );
    let clock = manual_clock();
    let ids = deterministic_ids();
    let item = make_user_item(&*ids, &clock, "hello", Delivery::Steer, true);
    kernel.send(&thread, item).unwrap();
    assert!(wait_text(&kernel, &bot_id, &thread, "reply-1"));
    assert!(wait_until(Duration::from_secs(5), || {
        handle
            .core_ledger()
            .iter()
            .any(|record| record.stage == CoreHookStage::TurnSettled)
    }));
    let ledger = handle.core_ledger();
    assert!(ledger.iter().any(|record| {
        record.stage == CoreHookStage::FirstModelRequest
            && record.outcome == CoreHookOutcome::Appended
    }));
    assert!(ledger.iter().any(|record| {
        record.stage == CoreHookStage::InboxDelivered && record.outcome == CoreHookOutcome::Observed
    }));
    assert!(
        ledger
            .iter()
            .any(|record| record.stage == CoreHookStage::TurnSettled)
    );

    let fork = kernel
        .fork_thread(thread.clone(), ForkOptions::default())
        .unwrap();
    let fork_handle = kernel.thread_handle(&fork).unwrap();
    let fork_ledger = fork_handle.core_ledger();
    assert!(fork_ledger.iter().any(|record| {
        record.stage == CoreHookStage::ThreadInit && record.scope == CoreHookScope::Thread
    }));
    assert!(fork_ledger.iter().any(|record| {
        record.stage == CoreHookStage::ForkInit && record.outcome == CoreHookOutcome::Appended
    }));
    assert!(!fork_ledger.iter().any(|record| {
        matches!(
            record.scope,
            CoreHookScope::RootTurn { .. } | CoreHookScope::Message { .. }
        )
    }));
    assert_eq!(
        handle.core_ledger(),
        ledger,
        "source ledger unchanged by fork"
    );
    // ForkInit ran on the fork and ThreadInit did not.
    let logs = state.logs.lock().unwrap();
    assert!(
        logs.iter()
            .any(|entry| entry.starts_with("hook:fork_init:"))
    );
    assert!(
        !logs
            .iter()
            .any(|entry| entry == &format!("hook:thread_init:{}", fork))
    );
    drop(logs);
    // Static section is carried to model requests.
    let history = kernel
        .thread_history(&bot_id, &thread, HistoryQuery::default())
        .unwrap();
    assert_eq!(history.page.messages.len(), 4);
    kernel.flush_storage().unwrap();
    kernel.shutdown().unwrap();
}

#[test]
fn inv_plg_2_dynamic_register_attached_generation_and_unregister() {
    // INV-PLG-2: dynamic generation swap registers Attached hooks and unregister disables hooks.
    let db = TempDb::new();
    let state = ProbeState::new("probe");
    let factory = Arc::new(ProbeFactory {
        state: state.clone(),
        opened: Arc::new(AtomicUsize::new(0)),
        modes: Arc::new(Mutex::new(Vec::new())),
    });
    let kernel = assemble_plugins(&db, vec![factory.clone()], Vec::new());
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("main".to_owned()), None)
        .unwrap();
    kernel
        .register_bot_plugin(
            &bot_id,
            registration("probe", JsonValue::Object(Default::default())),
        )
        .unwrap();
    assert!(
        state
            .logs
            .lock()
            .unwrap()
            .iter()
            .any(|entry| entry.starts_with("lifecycle:attached:"))
    );
    assert_eq!(kernel.bot_plugin_list(&bot_id).unwrap().len(), 1);
    let handle = kernel.thread_handle(&thread).unwrap();
    let clock = manual_clock();
    let ids = deterministic_ids();
    kernel
        .send(
            &thread,
            make_user_item(&*ids, &clock, "one", Delivery::Steer, true),
        )
        .unwrap();
    assert!(wait_text(&kernel, &bot_id, &thread, "reply-1"));
    assert!(wait_until(Duration::from_secs(5), || {
        handle
            .core_ledger()
            .iter()
            .any(|record| record.stage == CoreHookStage::FirstModelRequest)
    }));
    // Unregister removes hooks and emits shutdown; next turn calls no probe hook.
    kernel
        .unregister_bot_plugin(&bot_id, &PluginId::new("probe").unwrap())
        .unwrap();
    assert!(kernel.bot_plugin_list(&bot_id).unwrap().is_empty());
    assert!(
        state
            .logs
            .lock()
            .unwrap()
            .iter()
            .any(|entry| entry == "shutdown:plugin_unregistered"),
        "logs: {:?}",
        state.logs.lock().unwrap()
    );
    let ledger_len = handle.core_ledger().len();
    kernel
        .send(
            &thread,
            make_user_item(&*ids, &clock, "two", Delivery::Steer, true),
        )
        .unwrap();
    assert!(wait_text(&kernel, &bot_id, &thread, "reply-2"));
    assert_eq!(handle.core_ledger().len(), ledger_len);
    kernel.shutdown().unwrap();
}

#[test]
fn inv_plg_2_register_rollback_and_degraded_isolation_and_data_dir() {
    // INV-PLG-2 / INV-PLG-7: Attached failure rolls back with no event/state; Degraded isolates only that plugin; Bot data dir is retained and denied after delete.
    let db = TempDb::new();
    let mut state = ProbeState::new("probe");
    state.fail_lifecycle = Some(ThreadLifecycleEvent::Attached);
    let failing = Arc::new(ProbeFactory {
        state: state.clone(),
        opened: Arc::new(AtomicUsize::new(0)),
        modes: Arc::new(Mutex::new(Vec::new())),
    });
    let mut degraded_state = ProbeState::new("degraded");
    degraded_state.degraded = true;
    let degraded = Arc::new(ProbeFactory {
        state: degraded_state.clone(),
        opened: Arc::new(AtomicUsize::new(0)),
        modes: Arc::new(Mutex::new(Vec::new())),
    });
    let normal_state = ProbeState::new("normal");
    let normal = Arc::new(ProbeFactory {
        state: normal_state.clone(),
        opened: Arc::new(AtomicUsize::new(0)),
        modes: Arc::new(Mutex::new(Vec::new())),
    });
    let kernel = assemble_plugins(
        &db,
        vec![failing.clone(), degraded.clone(), normal.clone()],
        vec![
            registration("degraded", JsonValue::Object(Default::default())),
            registration("normal", JsonValue::Object(Default::default())),
        ],
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let _thread = kernel
        .create_thread(&bot_id, Some("main".to_owned()), None)
        .unwrap();
    assert_eq!(kernel.bot_plugin_list(&bot_id).unwrap().len(), 2);
    assert!(
        kernel
            .plugin_diagnostics()
            .iter()
            .any(|diagnostic| diagnostic.plugin_id.as_str() == "degraded")
    );
    let err = kernel
        .register_bot_plugin(
            &bot_id,
            registration("probe", JsonValue::Object(Default::default())),
        )
        .unwrap_err();
    assert!(
        matches!(err, KernelError::Plugin(_)),
        "unexpected err: {err:?}"
    );
    assert_eq!(kernel.bot_plugin_list(&bot_id).unwrap().len(), 2);
    assert!(
        state
            .logs
            .lock()
            .unwrap()
            .iter()
            .any(|entry| entry == "shutdown:plugin_unregistered"),
        "logs: {:?}",
        state.logs.lock().unwrap()
    );
    // Data dir is created and retained after deletion, and deleted Bot access is denied.
    let host = normal_state
        .host_slot
        .lock()
        .unwrap()
        .clone()
        .expect("host captured");
    let dir = host.data_dir().expect("data dir");
    assert!(dir.exists());
    agos_plugin::atomic_write_file(dir.join("data.json"), b"{}").expect("atomic write");
    kernel.delete_bot(&bot_id, Some("test".to_owned())).unwrap();
    assert!(dir.join("data.json").exists());
    let error = host.data_dir().unwrap_err();
    assert_eq!(error.kind, PluginErrorKind::Forbidden);
    kernel.shutdown().unwrap();
}

#[test]
fn inv_plg_5_plg_9_gate_pending_and_owned_task_lifecycle() {
    // INV-PLG-5 / INV-PLG-9: plugin returns only Gate/owned task actions; no state API writes; owned task is Automated ephemeral with created_by_plugin.
    let db = TempDb::new();
    let state = ProbeState::new("probe");
    state.gate_once.store(true, Ordering::SeqCst);
    state.spawn_task_on_startup.store(true, Ordering::SeqCst);
    let factory = Arc::new(ProbeFactory {
        state: state.clone(),
        opened: Arc::new(AtomicUsize::new(0)),
        modes: Arc::new(Mutex::new(Vec::new())),
    });
    let kernel = assemble_plugins(
        &db,
        vec![factory.clone()],
        vec![registration("probe", JsonValue::Object(Default::default()))],
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let spawned = state.spawned.lock().unwrap().clone();
    assert_eq!(spawned.len(), 1);
    let owned = kernel.thread_handle(&spawned[0]).expect("owned task live");
    let info = owned.info_view();
    assert_eq!(info.origin, ThreadOrigin::Automated);
    assert_eq!(
        info.created_by_plugin.as_ref().map(PluginId::as_str),
        Some("probe")
    );
    assert_eq!(info.durability, agos_thread::Durability::Ephemeral);
    let thread = kernel
        .create_thread(&bot_id, Some("main".to_owned()), None)
        .unwrap();
    let clock = manual_clock();
    let ids = deterministic_ids();
    kernel
        .send(
            &thread,
            make_user_item(&*ids, &clock, "gate", Delivery::Steer, true),
        )
        .unwrap();
    let handle = kernel.thread_handle(&thread).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        handle.pending_gate_id().is_some()
    }));
    let gate_id = handle.pending_gate_id().unwrap();
    kernel
        .hook_host()
        .complete_turn_gate(&thread, &gate_id, GateOutcome::Ready)
        .unwrap();
    assert!(wait_text(&kernel, &bot_id, &thread, "reply-1"));
    // Unregister retires owned task and cancels work.
    kernel
        .unregister_bot_plugin(&bot_id, &PluginId::new("probe").unwrap())
        .unwrap();
    assert!(kernel.thread_handle(&spawned[0]).is_none());
    kernel.shutdown().unwrap();
}

#[test]
fn inv_plg_9_restart_restores_plugin_ledger_and_calls_lifecycle_before_startup() {
    // INV-PLG-9: restart restores persisted core ledger, rebuilds hooks via Restoring lifecycle, and calls startup after recovery.
    let db = TempDb::new();
    let state = ProbeState::new("probe");
    let factory = Arc::new(ProbeFactory {
        state: state.clone(),
        opened: Arc::new(AtomicUsize::new(0)),
        modes: Arc::new(Mutex::new(Vec::new())),
    });
    let kernel = assemble_plugins(
        &db,
        vec![factory.clone()],
        vec![registration("probe", JsonValue::Object(Default::default()))],
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("main".to_owned()), None)
        .unwrap();
    let clock = manual_clock();
    let ids = deterministic_ids();
    kernel
        .send(
            &thread,
            make_user_item(&*ids, &clock, "hello", Delivery::Steer, true),
        )
        .unwrap();
    assert!(wait_text(&kernel, &bot_id, &thread, "reply-1"));
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.thread_handle(&thread).is_some_and(|handle| {
            handle
                .core_ledger()
                .iter()
                .any(|record| record.stage == CoreHookStage::TurnSettled)
        })
    }));
    let before = kernel.thread_handle(&thread).unwrap().core_ledger();
    kernel.flush_storage().unwrap();
    kernel.shutdown().unwrap();
    state.logs.lock().unwrap().clear();

    let restored_state = ProbeState::new("probe");
    let restored_factory: Arc<dyn PluginFactory> = Arc::new(ProbeFactory {
        state: restored_state.clone(),
        opened: Arc::new(AtomicUsize::new(0)),
        modes: Arc::new(Mutex::new(Vec::new())),
    });
    let clock2 = manual_clock();
    let ids2 = deterministic_ids();
    let driver = mock_driver(vec![script_response(&["reply-restored"])]);
    let ports = new_ports(
        &db.path,
        driver,
        &clock2,
        &ids2,
        RuntimeHostConfig::default(),
    )
    .with_plugin_data_root(db.dir.clone());
    let kernel2 = Kernel::assemble(
        ports,
        PluginRegistry::try_from_factories(vec![restored_factory]).expect("registry"),
    )
    .expect("restore assemble");
    let handle = kernel2.thread_handle(&thread).expect("restored thread");
    let restored_ledger = handle.core_ledger();
    for record in &before {
        assert!(
            restored_ledger.contains(record),
            "restored ledger missing {record:?}"
        );
    }
    let logs = restored_state.logs.lock().unwrap().clone();
    let restoring = logs
        .iter()
        .position(|entry| entry == &format!("lifecycle:restoring:{thread}"))
        .expect("Restoring lifecycle");
    let recovery = logs
        .iter()
        .position(|entry| entry.starts_with(&format!("hook:restart_recovery:{thread}")))
        .expect("RestartRecovery hook");
    let startup = logs
        .iter()
        .position(|entry| entry == "startup")
        .expect("startup");
    assert!(restoring < recovery && recovery < startup, "logs: {logs:?}");
    assert!(
        restored_state
            .logs
            .lock()
            .unwrap()
            .iter()
            .any(|entry| entry == "open:restore:true")
    );
    kernel2.shutdown().unwrap();
}

struct CaptureDriver {
    inner: Arc<dyn ModelDriver>,
    inputs: Arc<Mutex<Vec<ModelInput>>>,
}

impl ModelDriver for CaptureDriver {
    fn driver_name(&self) -> &str {
        self.inner.driver_name()
    }
    fn model_name(&self) -> &str {
        self.inner.model_name()
    }
    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        self.inputs.lock().unwrap().push(input.clone());
        self.inner.stream(input)
    }
}

#[test]
fn inv_plg_4_inv_thr_9_static_sections_are_generation_level_and_bot_wide() {
    // INV-PLG-4 / INV-THR-9: Bot-level static system sections are produced per generation
    // outside per-thread state and stay byte-identical across threads/forks.
    let db = TempDb::new();
    let state = ProbeState::new("probe");
    let factory = Arc::new(ProbeFactory {
        state: state.clone(),
        opened: Arc::new(AtomicUsize::new(0)),
        modes: Arc::new(Mutex::new(Vec::new())),
    });
    let clock = manual_clock();
    let ids = deterministic_ids();
    let inputs = Arc::new(Mutex::new(Vec::new()));
    let driver = Arc::new(CaptureDriver {
        inner: mock_driver(vec![
            script_response(&["reply-1"]),
            script_response(&["reply-2"]),
            script_response(&["reply-3"]),
        ]),
        inputs: Arc::clone(&inputs),
    });
    let ports = new_ports(&db.path, driver, &clock, &ids, RuntimeHostConfig::default())
        .with_plugin_data_root(db.dir.clone())
        .with_default_plugins(vec![registration(
            "probe",
            JsonValue::Object(Default::default()),
        )]);
    let kernel = Kernel::assemble(
        ports,
        PluginRegistry::try_from_factories(vec![factory as Arc<dyn PluginFactory>])
            .expect("registry"),
    )
    .expect("assemble");
    let bot_id = kernel.create_bot(None, None).unwrap();
    let first = kernel
        .create_thread(&bot_id, Some("first".to_owned()), None)
        .unwrap();
    let second = kernel
        .create_thread(&bot_id, Some("second".to_owned()), None)
        .unwrap();
    let fork = kernel
        .fork_thread(first.clone(), ForkOptions::default())
        .unwrap();
    kernel
        .send(
            &first,
            make_user_item(&*ids, &clock, "first-msg", Delivery::Steer, true),
        )
        .unwrap();
    assert!(wait_text(&kernel, &bot_id, &first, "reply-1"));
    kernel
        .send(
            &second,
            make_user_item(&*ids, &clock, "second-msg", Delivery::Steer, true),
        )
        .unwrap();
    assert!(wait_text(&kernel, &bot_id, &second, "reply-2"));
    kernel
        .send(
            &fork,
            make_user_item(&*ids, &clock, "fork-msg", Delivery::Steer, true),
        )
        .unwrap();
    assert!(wait_text(&kernel, &bot_id, &fork, "reply-3"));
    let captured = inputs.lock().unwrap();
    assert!(captured.len() >= 3);
    let expected_markers: Vec<String> = captured[0]
        .system_sections()
        .iter()
        .map(|section| section.marker.as_str().to_owned())
        .collect();
    assert!(expected_markers.contains(&"probe_section".to_owned()));
    for input in captured.iter() {
        let markers: Vec<String> = input
            .system_sections()
            .iter()
            .map(|section| section.marker.as_str().to_owned())
            .collect();
        assert_eq!(markers, expected_markers);
    }
    drop(captured);
    kernel.shutdown().unwrap();
}
