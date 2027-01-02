#![allow(missing_docs)]
mod support;

use agos_domain::*;
use agos_kernel::*;
use agos_model::*;
use agos_plugin::*;
use agos_runtime_host::ManualClock;
use agos_storage::Storage;
use agos_thread::*;
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use support::*;

fn jv_obj(entries: &[(&str, JsonValue)]) -> JsonValue {
    JsonValue::Object(
        entries
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect(),
    )
}

type GatePair = (Arc<(Mutex<bool>, Condvar)>, Arc<(Mutex<bool>, Condvar)>);

#[derive(Clone)]
struct P1bState {
    manifest: PluginManifest,
    logs: Arc<Mutex<Vec<String>>>,
    host: Arc<Mutex<Option<Arc<dyn PluginHost>>>>,
    register_hooks: bool,
    init_blocks: Arc<Mutex<Vec<PluginBlockDraft>>>,
    fork_blocks: Arc<Mutex<Vec<PluginBlockDraft>>>,
    first_blocks: Arc<Mutex<Vec<PluginBlockDraft>>>,
    delete_gate: Option<GatePair>,
}

impl P1bState {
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
            register_hooks: true,
            init_blocks: Arc::new(Mutex::new(Vec::new())),
            fork_blocks: Arc::new(Mutex::new(Vec::new())),
            first_blocks: Arc::new(Mutex::new(Vec::new())),
            delete_gate: None,
        }
    }
    fn log(&self, entry: impl Into<String>) {
        self.logs.lock().unwrap().push(entry.into());
    }
    fn set_manifest(&mut self, capabilities: BTreeSet<Capability>) {
        self.manifest = PluginManifest::new(
            PluginId::new(self.manifest.id.as_str()).unwrap(),
            PluginVersion::new(1, 0, 0),
            capabilities,
            BTreeSet::new(),
        );
    }
}

struct P1bFactory {
    state: P1bState,
}

impl PluginFactory for P1bFactory {
    fn manifest(&self) -> PluginManifest {
        self.state.manifest.clone()
    }
    fn validate_config(&self, config: &JsonValue) -> Result<(), PluginError> {
        agos_domain::validate_plugin_config(config).map_err(PluginError::invalid_config)
    }
    fn open(&self, ctx: PluginOpenCtx) -> Result<Arc<dyn BotPlugin>, PluginOpenError> {
        self.state.log(format!("open:{}", ctx.mode.as_str()));
        *self.state.host.lock().unwrap() = Some(Arc::clone(&ctx.host));
        Ok(Arc::new(P1bPlugin {
            state: self.state.clone(),
        }))
    }
}

struct P1bPlugin {
    state: P1bState,
}

impl BotPlugin for P1bPlugin {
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
        if !self.state.register_hooks {
            return Ok(());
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
            ThreadHookStage::ThreadInit => {
                let blocks = self.state.init_blocks.lock().unwrap().clone();
                if blocks.is_empty() {
                    HookOutcome::Empty
                } else {
                    HookOutcome::Propose(ProposalSet {
                        blocks,
                        core_blocks: Vec::new(),
                    })
                }
            }
            ThreadHookStage::FirstModelRequest => {
                let blocks = self.state.first_blocks.lock().unwrap().clone();
                if blocks.is_empty() {
                    HookOutcome::Empty
                } else {
                    HookOutcome::Propose(ProposalSet {
                        blocks,
                        core_blocks: Vec::new(),
                    })
                }
            }
            ThreadHookStage::WakeSync => HookOutcome::Empty,
            ThreadHookStage::ForkInit => {
                let blocks = self.state.fork_blocks.lock().unwrap().clone();
                HookOutcome::Fork(ForkInitResult {
                    blocks,
                    core_blocks: Vec::new(),
                })
            }
            ThreadHookStage::PreResponseGate => HookOutcome::Gate(PluginGateDecision::Proceed),
            ThreadHookStage::RestartRecovery => HookOutcome::Empty,
            ThreadHookStage::TurnSettled
            | ThreadHookStage::ThreadClosed
            | ThreadHookStage::InboxDelivered => HookOutcome::Observed,
        }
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
    fn startup(&self, _ctx: &BotStartupCtx) -> Result<(), PluginError> {
        self.state.log("startup");
        Ok(())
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

struct BlockingOpenFactory {
    state: P1bState,
    entered: Arc<(Mutex<bool>, Condvar)>,
    release: Arc<(Mutex<bool>, Condvar)>,
}

impl PluginFactory for BlockingOpenFactory {
    fn manifest(&self) -> PluginManifest {
        self.state.manifest.clone()
    }
    fn validate_config(&self, config: &JsonValue) -> Result<(), PluginError> {
        agos_domain::validate_plugin_config(config).map_err(PluginError::invalid_config)
    }
    fn open(&self, ctx: PluginOpenCtx) -> Result<Arc<dyn BotPlugin>, PluginOpenError> {
        *self.state.host.lock().unwrap() = Some(Arc::clone(&ctx.host));
        {
            let (lock, cv) = &*self.entered;
            let mut flag = lock.lock().unwrap();
            *flag = true;
            cv.notify_all();
        }
        {
            let (lock, cv) = &*self.release;
            let mut flag = lock.lock().unwrap();
            while !*flag {
                flag = cv.wait(flag).unwrap_or_else(|e| e.into_inner());
            }
        }
        Ok(Arc::new(P1bPlugin {
            state: self.state.clone(),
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

fn wait_log(state: &P1bState, needle: &str, count: usize) -> bool {
    wait_until(Duration::from_secs(5), || {
        state
            .logs
            .lock()
            .unwrap()
            .iter()
            .filter(|entry| entry.contains(needle))
            .count()
            >= count
    })
}

fn wait_for_plugin_block(kernel: &Kernel, bot: &BotId, thread: &ThreadId) -> Message {
    wait_until(Duration::from_secs(5), || {
        kernel
            .thread_history(bot, thread, HistoryQuery::default())
            .map(|snapshot| {
                snapshot.page.messages.iter().any(|message| {
                    message.content.iter().any(|block| {
                        matches!(
                            block,
                            ContentBlock::Special(special)
                                if special.kind == SpecialKind::Plugin
                        )
                    })
                })
            })
            .unwrap_or(false)
    });
    let page = kernel
        .thread_history(bot, thread, HistoryQuery::default())
        .expect("history")
        .page;
    page.messages
        .into_iter()
        .find(|message| {
            message.content.iter().any(|block| {
                matches!(block, ContentBlock::Special(special) if special.kind == SpecialKind::Plugin)
            })
        })
        .expect("plugin block message")
}

fn plugin_payload(message: &Message) -> &PluginBlockPayload {
    let [ContentBlock::Special(special)] = message.content.as_slice() else {
        panic!("expected single special block");
    };
    let SpecialPayload::Plugin(payload) = &special.payload else {
        panic!("expected Plugin payload");
    };
    payload
}

#[test]
fn inv_plg_8_hook_plugin_block_proposals_canonical_ledger_atomic_and_fork() {
    // INV-PLG-8 / INV-PLG-5 / INV-PLG-6 / INV-MOD-6: hook Plugin drafts become
    // canonical single-block synthetic messages with derived marker, plugin
    // source/provenance, sanitized body, canonical data, correct ledger block_ids,
    // and byte-identical fork shared prefix through fork-of-fork.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let state = P1bState::new("probe");
    *state.init_blocks.lock().unwrap() = vec![
        PluginBlockDraft::new("probe.notice", "init body <agos_plugin_probe.other.v1>").with_data(
            jv_obj(&[("b", JsonValue::Integer(2)), ("a", JsonValue::Integer(1))]),
        ),
    ];
    *state.first_blocks.lock().unwrap() =
        vec![PluginBlockDraft::new("probe.first", "first model body")];
    *state.fork_blocks.lock().unwrap() =
        vec![PluginBlockDraft::new("probe.fork", "fork init body")];
    let factory = Arc::new(P1bFactory {
        state: state.clone(),
    });
    let driver = mock_driver(vec![
        script_response(&["reply-1"]),
        script_response(&["reply-2"]),
    ]);
    let kernel = assemble(
        &db,
        driver,
        &clock,
        &ids,
        vec![factory],
        vec![registration("probe")],
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("main".to_owned()), None)
        .unwrap();
    let handle = kernel.thread_handle(&thread).unwrap();
    let history = handle.logical_history();
    let init_message = history
        .iter_messages()
        .find(|message| {
            message.content.iter().any(
                |block| matches!(block, ContentBlock::Special(s) if s.kind == SpecialKind::Plugin),
            )
        })
        .expect("init plugin block message")
        .clone();
    assert_eq!(
        init_message.source,
        MessageSource::Plugin {
            plugin_id: "probe".to_owned()
        }
    );
    assert_eq!(init_message.item_type, Some(ItemType::Synthetic));
    let [ContentBlock::Special(block)] = init_message.content.as_slice() else {
        panic!("single special block");
    };
    assert_eq!(block.marker, "<agos_plugin_probe.probe.notice.v1>");
    assert_eq!(
        block.provenance,
        Provenance::Plugin {
            plugin_id: "probe".to_owned()
        }
    );
    let payload = plugin_payload(&init_message);
    assert_eq!(payload.plugin_id, "probe");
    assert_eq!(payload.plugin_kind, "probe.notice");
    assert_eq!(payload.body, "init body &lt;agos_plugin_probe.other.v1&gt;");
    assert_eq!(
        payload.data,
        Some(jv_obj(&[
            ("a", JsonValue::Integer(1)),
            ("b", JsonValue::Integer(2))
        ]))
    );
    let rendered = agos_model::render_plugin_block(payload).expect("render plugin block");
    assert_eq!(
        rendered,
        format!(
            "{}\n{}\n</agos_plugin_probe.probe.notice.v1>",
            block.marker, payload.body
        )
    );
    assert_eq!(rendered.matches(&block.marker).count(), 1);
    assert!(!rendered.contains("\"a\""), "data must not render");

    // Ledger block_ids reference the canonical message in the same durable history.
    let ledger = handle.core_ledger();
    let init_record = ledger
        .iter()
        .find(|record| record.stage == CoreHookStage::ThreadInit)
        .expect("ThreadInit ledger record");
    assert_eq!(init_record.outcome, CoreHookOutcome::Appended);
    assert_eq!(init_record.block_ids, vec![init_message.id.clone()]);
    assert_eq!(
        init_record.owner,
        CoreHookOwner::Plugin {
            plugin_id: "probe".to_owned()
        }
    );
    assert!(history.iter_events().any(|event| matches!(
        &event.payload,
        EventPayload::MessageAppended(message) if message.id == init_message.id
    )));
    assert!(history.iter_events().any(|event| matches!(
        &event.payload,
        EventPayload::ThreadHookExecuted(record)
            if record.stage == CoreHookStage::ThreadInit
                && record.block_ids == vec![init_message.id.clone()]
    )));

    // First model request introduces another Plugin block whose ledger block_ids match.
    kernel
        .send(
            &thread,
            make_user_item(&*ids, &clock, "hello", Delivery::Steer, true),
        )
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel
            .thread_history(&bot_id, &thread, HistoryQuery::default())
            .map(|snapshot| {
                snapshot.page.messages.iter().any(|message| {
                    message.content.iter().any(|block| {
                        matches!(block, ContentBlock::Special(s) if s.kind == SpecialKind::Plugin)
                    }) && plugin_payload(message).plugin_kind == "probe.first"
                })
            })
            .unwrap_or(false)
    }));
    let first_message = handle
        .logical_history()
        .iter_messages()
        .find(|message| {
            message.content.iter().any(
                |block| matches!(block, ContentBlock::Special(s) if s.kind == SpecialKind::Plugin),
            ) && plugin_payload(message).plugin_kind == "probe.first"
        })
        .cloned()
        .expect("first model plugin block");
    let first_record = handle
        .core_ledger()
        .into_iter()
        .find(|record| record.stage == CoreHookStage::FirstModelRequest)
        .expect("FirstModelRequest ledger");
    assert_eq!(first_record.block_ids, vec![first_message.id.clone()]);
    assert_eq!(first_record.outcome, CoreHookOutcome::Appended);
    assert!(wait_until(Duration::from_secs(5), || {
        kernel
            .thread_history(&bot_id, &thread, HistoryQuery::default())
            .map(|snapshot| {
                snapshot.page.messages.iter().any(|message| {
                    message
                        .content
                        .iter()
                        .any(|block| block.text_content() == Some("reply-1"))
                })
            })
            .unwrap_or(false)
    }));

    // Host own_blocks returns only this plugin's generic envelope views with filter/limit.
    let host = state.host.lock().unwrap().clone().expect("host captured");
    let own = host
        .own_blocks(&thread, &OwnBlockQuery::default())
        .expect("own blocks");
    assert_eq!(own.len(), 2);
    assert_eq!(own[0].plugin_kind, "probe.notice");
    assert_eq!(own[0].marker, "<agos_plugin_probe.probe.notice.v1>");
    assert_eq!(own[0].format_version, 1);
    assert!(own[0].data.is_some());
    assert_eq!(own[1].plugin_kind, "probe.first");
    let filtered = host
        .own_blocks(
            &thread,
            &OwnBlockQuery {
                plugin_kind: Some("probe.first".to_owned()),
                limit: None,
            },
        )
        .expect("filtered own blocks");
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].plugin_kind, "probe.first");
    let limited = host
        .own_blocks(
            &thread,
            &OwnBlockQuery {
                plugin_kind: None,
                limit: Some(1),
            },
        )
        .expect("limited own blocks");
    assert_eq!(limited.len(), 1);

    // Fork/fork-of-fork share the source prefix byte-identically and append only
    // their own ForkInit Plugin blocks.
    let source_messages: Vec<_> = kernel
        .thread_history(&bot_id, &thread, HistoryQuery::default())
        .unwrap()
        .page
        .messages;
    let fork = kernel
        .fork_thread(thread.clone(), ForkOptions::default())
        .unwrap();
    let fork_messages: Vec<_> = kernel
        .thread_history(&bot_id, &fork, HistoryQuery::default())
        .unwrap()
        .page
        .messages;
    assert!(fork_messages.len() > source_messages.len());
    assert_eq!(
        fork_messages[..source_messages.len()]
            .iter()
            .map(|message| (message.source.clone(), message.content.clone()))
            .collect::<Vec<_>>(),
        source_messages
            .iter()
            .map(|message| (message.source.clone(), message.content.clone()))
            .collect::<Vec<_>>()
    );
    let fork_blocks: Vec<_> = fork_messages
        .iter()
        .filter_map(|message| {
            if message.content.iter().any(
                |block| matches!(block, ContentBlock::Special(s) if s.kind == SpecialKind::Plugin),
            ) && plugin_payload(message).plugin_kind == "probe.fork"
            {
                Some(plugin_payload(message).body.clone())
            } else {
                None
            }
        })
        .collect();
    assert_eq!(fork_blocks, vec!["fork init body".to_owned()]);
    let fork_of_fork = kernel
        .fork_thread(fork.clone(), ForkOptions::default())
        .unwrap();
    let fof_messages: Vec<_> = kernel
        .thread_history(&bot_id, &fork_of_fork, HistoryQuery::default())
        .unwrap()
        .page
        .messages;
    assert!(fof_messages.len() > fork_messages.len());
    assert_eq!(
        fof_messages[..fork_messages.len()]
            .iter()
            .map(|message| (message.source.clone(), message.content.clone()))
            .collect::<Vec<_>>(),
        fork_messages
            .iter()
            .map(|message| (message.source.clone(), message.content.clone()))
            .collect::<Vec<_>>()
    );
    kernel.flush_storage().unwrap();
    kernel.shutdown().unwrap();
    let storage = Storage::open(&db.path).unwrap();
    storage.load_history_graph().unwrap();
    storage.rebuild_projections().unwrap();
}

#[test]
fn inv_plg_8_enqueue_plugin_block_owned_task_and_rejections() {
    // INV-PLG-5 / INV-PLG-8: enqueue_plugin_block validates owner/capability/thread,
    // delivers owned-task or registered-hook threads, and rejects invalid drafts
    // and cross-bot/terminal/unknown targets.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let state = P1bState::new("probe");
    let factory = Arc::new(P1bFactory {
        state: state.clone(),
    });
    let driver = mock_driver(vec![
        script_response(&["reply-1"]),
        script_response(&["reply-2"]),
        script_response(&["reply-3"]),
    ]);
    let kernel = assemble(
        &db,
        driver,
        &clock,
        &ids,
        vec![factory],
        vec![registration("probe")],
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("main".to_owned()), None)
        .unwrap();
    let host = state.host.lock().unwrap().clone().expect("host captured");

    // Registered-hook user thread accepts a validated Plugin block.
    let id = host
        .enqueue_plugin_block(
            &thread,
            PluginBlockDraft::new("probe.enqueue", "registered hook body")
                .with_data(jv_obj(&[("k", JsonValue::String("v".to_owned()))])),
            EnqueueOptions {
                wake: true,
                delivery: Delivery::Steer,
            },
        )
        .expect("enqueue on registered hook thread");
    let message = wait_for_plugin_block(&kernel, &bot_id, &thread);
    assert_eq!(message.id, id);
    assert_eq!(
        message.source,
        MessageSource::Plugin {
            plugin_id: "probe".to_owned()
        }
    );
    let payload = plugin_payload(&message);
    assert_eq!(payload.plugin_kind, "probe.enqueue");
    assert_eq!(payload.body, "registered hook body");
    assert_eq!(
        payload.data,
        Some(jv_obj(&[("k", JsonValue::String("v".to_owned()))]))
    );

    // Owned task thread accepts a Plugin block.
    let owned = host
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
        .expect("spawn owned task");
    let owned_id = host
        .enqueue_plugin_block(
            &owned,
            PluginBlockDraft::new("probe.task", "owned task body"),
            EnqueueOptions::default(),
        )
        .expect("enqueue on owned task");
    let owned_message = wait_for_plugin_block(&kernel, &bot_id, &owned);
    assert_eq!(owned_message.id, owned_id);
    assert_eq!(plugin_payload(&owned_message).plugin_kind, "probe.task");

    // Unknown and cross-bot targets are rejected.
    let unknown = ids.next_thread_id();
    assert_eq!(
        host.enqueue_plugin_block(
            &unknown,
            PluginBlockDraft::new("probe.x", "b"),
            EnqueueOptions::default()
        ),
        Err(HostError::NotFound)
    );
    let bot2 = kernel.create_bot(None, None).unwrap();
    let thread2 = kernel
        .create_thread(&bot2, Some("other".to_owned()), None)
        .unwrap();
    assert!(matches!(
        host.enqueue_plugin_block(
            &thread2,
            PluginBlockDraft::new("probe.x", "b"),
            EnqueueOptions::default()
        ),
        Err(HostError::Conflict(_))
    ));

    // Invalid drafts are rejected before enqueue.
    let before = kernel
        .thread_history(&bot_id, &thread, HistoryQuery::default())
        .unwrap()
        .page
        .messages
        .len();
    for draft in [
        PluginBlockDraft::new("Bad Kind", "body"),
        PluginBlockDraft::new("probe.bad", ""),
        PluginBlockDraft::new("probe.bad", "   "),
        PluginBlockDraft::new("probe.bad", "body").with_data(JsonValue::Null),
        PluginBlockDraft::new("probe.bad", "body").with_data(JsonValue::Float(1.5)),
        PluginBlockDraft::new("probe.bad", "b").with_data(JsonValue::String("x".repeat(70 * 1024))),
        PluginBlockDraft::new("probe.bad", "x".repeat(PLUGIN_BLOCK_MAX_BODY_BYTES + 1)),
    ] {
        assert!(
            matches!(
                host.enqueue_plugin_block(&thread, draft, EnqueueOptions::default()),
                Err(HostError::Invalid(_))
            ),
            "invalid draft accepted"
        );
    }
    let after = kernel
        .thread_history(&bot_id, &thread, HistoryQuery::default())
        .unwrap()
        .page
        .messages
        .len();
    assert_eq!(before, after);

    // Terminal thread rejects enqueue.
    kernel
        .terminate_thread(&thread, Some("stop".to_owned()))
        .unwrap();
    assert!(matches!(
        host.enqueue_plugin_block(
            &thread,
            PluginBlockDraft::new("probe.x", "after close"),
            EnqueueOptions::default()
        ),
        Err(HostError::Conflict(_)) | Err(HostError::NotFound)
    ));
    kernel.shutdown().unwrap();

    // Missing SpecialBlocks and missing hook/ownership authorization rejections.
    let db2 = TempDb::new();
    let mut limited_state = P1bState::new("limited");
    limited_state.set_manifest(BTreeSet::from([
        Capability::ThreadHooks,
        Capability::PreResponseGate,
    ]));
    let limited_state_for_test = limited_state.clone();
    let db3 = TempDb::new();
    #[allow(unused_variables)]
    let _ = db3;
    let kernel2 = assemble(
        &db2,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![Arc::new(P1bFactory {
            state: limited_state,
        })],
        vec![registration("limited")],
    );
    let bot = kernel2.create_bot(None, None).unwrap();
    let thread = kernel2
        .create_thread(&bot, Some("t".to_owned()), None)
        .unwrap();
    let limited_host = limited_state_for_test
        .host
        .lock()
        .unwrap()
        .clone()
        .expect("limited host");
    assert!(matches!(
        limited_host.enqueue_plugin_block(
            &thread,
            PluginBlockDraft::new("limited.x", "body"),
            EnqueueOptions::default()
        ),
        Err(HostError::Conflict(_))
    ));
    kernel2.shutdown().unwrap();

    let db4 = TempDb::new();
    let mut nohooks_state = P1bState::new("nohooks");
    nohooks_state.set_manifest(BTreeSet::from([
        Capability::SpecialBlocks,
        Capability::InternalTasks,
    ]));
    nohooks_state.register_hooks = false;
    let nohooks_clone = nohooks_state.clone();
    let kernel3 = assemble(
        &db4,
        mock_driver(vec![
            script_response(&["reply-a"]),
            script_response(&["reply-b"]),
        ]),
        &clock,
        &ids,
        vec![Arc::new(P1bFactory {
            state: nohooks_state,
        })],
        vec![registration("nohooks")],
    );
    let bot = kernel3.create_bot(None, None).unwrap();
    let thread = kernel3
        .create_thread(&bot, Some("t".to_owned()), None)
        .unwrap();
    let nohooks_host = nohooks_clone
        .host
        .lock()
        .unwrap()
        .clone()
        .expect("nohooks host");
    assert!(matches!(
        nohooks_host.enqueue_plugin_block(
            &thread,
            PluginBlockDraft::new("nohooks.x", "body"),
            EnqueueOptions::default()
        ),
        Err(HostError::Conflict(_))
    ));
    let owned = nohooks_host
        .spawn_task_thread(TaskSpec {
            bot_id: bot.clone(),
            title: "owned".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: agos_thread::Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                ..ForkOptions::default()
            },
        })
        .expect("owned task");
    nohooks_host
        .enqueue_plugin_block(
            &owned,
            PluginBlockDraft::new("nohooks.task", "owned only body"),
            EnqueueOptions::default(),
        )
        .expect("owned task enqueue");
    assert_eq!(
        plugin_payload(&wait_for_plugin_block(&kernel3, &bot, &owned)).plugin_kind,
        "nohooks.task"
    );
    kernel3.shutdown().unwrap();
}

#[test]
fn inv_plg_8_unknown_plugin_history_restores_and_renders_generically() {
    // INV-PLG-8 / INV-PERS-11: unregistered/unknown plugin old Plugin blocks
    // restore, project, and render by body without initializing any plugin.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let state = P1bState::new("ghost");
    *state.init_blocks.lock().unwrap() = vec![
        PluginBlockDraft::new("ghost.notice", "ghost body")
            .with_data(jv_obj(&[("rev", JsonValue::Integer(7))])),
    ];
    let kernel = assemble(
        &db,
        mock_driver(vec![script_response(&["reply-1"])]),
        &clock,
        &ids,
        vec![Arc::new(P1bFactory {
            state: state.clone(),
        })],
        vec![registration("ghost")],
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("main".to_owned()), None)
        .unwrap();
    let original = plugin_payload(&wait_for_plugin_block(&kernel, &bot_id, &thread)).clone();
    kernel
        .unregister_bot_plugin(&bot_id, &PluginId::new("ghost").unwrap())
        .unwrap();
    kernel.flush_storage().unwrap();
    kernel.shutdown().unwrap();

    // Reopen with no ghost factory/registration: the old Plugin block remains valid.
    let reopened_state = P1bState::new("ghost");
    let driver = mock_driver(vec![script_response(&["reply-2"])]);
    let ports = new_ports(&db.path, driver, &clock, &ids, RuntimeHostConfig::default())
        .with_plugin_data_root(db.dir.clone());
    let reopened = Kernel::assemble(
        ports,
        PluginRegistry::try_from_factories(Vec::new()).expect("empty registry"),
    )
    .expect("reopen");
    assert!(reopened_state.logs.lock().unwrap().is_empty());
    let handle = reopened.thread_handle(&thread).expect("restored thread");
    let restored_message = handle
        .logical_history()
        .iter_messages()
        .find(|message| {
            message.content.iter().any(
                |block| matches!(block, ContentBlock::Special(s) if s.kind == SpecialKind::Plugin),
            )
        })
        .cloned()
        .expect("restored plugin block");
    assert_eq!(plugin_payload(&restored_message), &original);
    let rendered = agos_model::render_plugin_block(&original).expect("render unknown plugin block");
    assert!(rendered.starts_with("<agos_plugin_ghost.ghost.notice.v1>"));
    assert!(rendered.contains("ghost body"));
    let fork = reopened
        .fork_thread(thread.clone(), ForkOptions::default())
        .unwrap();
    let fork_message = reopened
        .thread_history(&bot_id, &fork, HistoryQuery::default())
        .unwrap()
        .page
        .messages
        .into_iter()
        .find(|message| {
            message.content.iter().any(
                |block| matches!(block, ContentBlock::Special(s) if s.kind == SpecialKind::Plugin),
            )
        })
        .expect("fork shared plugin block");
    assert_eq!(plugin_payload(&fork_message), &original);
    reopened.shutdown().unwrap();
}

#[test]
fn followup_spawn_and_wake_acquire_bot_lifecycle_lock() {
    // INV-PLG-2 / INV-KER-2: spawn_task_thread and wake_thread serialize with
    // Bot lifecycle operations under the per-Bot lifecycle lock.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let entered = Arc::new((Mutex::new(false), Condvar::new()));
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let factory = Arc::new(BlockingOpenFactory {
        state: P1bState::new("blocker"),
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    });
    let kernel = Arc::new(assemble(
        &db,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![factory],
        Vec::new(),
    ));
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("t".to_owned()), None)
        .unwrap();
    let k_register = Arc::clone(&kernel);
    let bot_register = bot_id.clone();
    let register = std::thread::spawn(move || {
        k_register.register_bot_plugin(&bot_register, registration("blocker"))
    });
    {
        let (lock, cv) = &*entered;
        let mut flag = lock.lock().unwrap();
        while !*flag {
            flag = cv.wait(flag).unwrap_or_else(|e| e.into_inner());
        }
    }
    let (spawn_tx, spawn_rx) = mpsc::channel();
    let k_spawn = Arc::clone(&kernel);
    let bot_spawn = bot_id.clone();
    let spawn = std::thread::spawn(move || {
        let result = k_spawn.hook_host().spawn_task_thread(TaskSpec {
            bot_id: bot_spawn,
            title: "waiting".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: agos_thread::Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                ..ForkOptions::default()
            },
        });
        let _ = spawn_tx.send(result);
    });
    let (wake_tx, wake_rx) = mpsc::channel();
    let k_wake = Arc::clone(&kernel);
    let thread_wake = thread.clone();
    let wake_item = make_user_item(&*ids, &clock, "waiting-wake", Delivery::Queue, false);
    let wake_id = wake_item.id.clone();
    let wake = std::thread::spawn(move || {
        let result = k_wake
            .hook_host()
            .wake_thread(&thread_wake, WakeInput::new(wake_item));
        let _ = wake_tx.send(result);
    });
    assert!(spawn_rx.recv_timeout(Duration::from_millis(120)).is_err());
    assert!(wake_rx.recv_timeout(Duration::from_millis(120)).is_err());
    {
        let (lock, cv) = &*release;
        let mut flag = lock.lock().unwrap();
        *flag = true;
        cv.notify_all();
    }
    register.join().unwrap().unwrap();
    let spawned = spawn_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("spawn resumed")
        .expect("spawn ok");
    wake_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("wake resumed")
        .expect("wake ok");
    spawn.join().unwrap();
    wake.join().unwrap();
    assert!(kernel.thread_handle(&spawned).is_some());
    assert!(wait_until(Duration::from_secs(5), || {
        kernel
            .inbox(&thread)
            .map(|items| items.iter().any(|item| item.id == wake_id))
            .unwrap_or(false)
    }));
    kernel.shutdown().unwrap();
}

#[test]
fn followup_spawn_and_wake_wait_for_bot_delete_and_reject_after() {
    // INV-PLG-2 / INV-KER-2: delete_bot holds the Bot lifecycle lock across
    // plugin deletion; concurrent spawn/wake wait and then observe deleted Bot.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let entered = Arc::new((Mutex::new(false), Condvar::new()));
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let mut state = P1bState::new("blockdelete");
    state.delete_gate = Some((Arc::clone(&entered), Arc::clone(&release)));
    let kernel = Arc::new(assemble(
        &db,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![Arc::new(P1bFactory { state })],
        vec![registration("blockdelete")],
    ));
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("t".to_owned()), None)
        .unwrap();
    let k_delete = Arc::clone(&kernel);
    let bot_delete = bot_id.clone();
    let delete =
        std::thread::spawn(move || k_delete.delete_bot(&bot_delete, Some("bye".to_owned())));
    {
        let (lock, cv) = &*entered;
        let mut flag = lock.lock().unwrap();
        while !*flag {
            flag = cv.wait(flag).unwrap_or_else(|e| e.into_inner());
        }
    }
    let (spawn_tx, spawn_rx) = mpsc::channel();
    let k_spawn = Arc::clone(&kernel);
    let bot_spawn = bot_id.clone();
    let spawn = std::thread::spawn(move || {
        let result = k_spawn.hook_host().spawn_task_thread(TaskSpec {
            bot_id: bot_spawn,
            title: "race".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: agos_thread::Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                ..ForkOptions::default()
            },
        });
        let _ = spawn_tx.send(result);
    });
    let (wake_tx, wake_rx) = mpsc::channel();
    let k_wake = Arc::clone(&kernel);
    let thread_wake = thread.clone();
    let wake = std::thread::spawn(move || {
        let item = make_user_item(&*ids, &clock, "race-wake", Delivery::Steer, false);
        let result = k_wake
            .hook_host()
            .wake_thread(&thread_wake, WakeInput::new(item));
        let _ = wake_tx.send(result);
    });
    assert!(spawn_rx.recv_timeout(Duration::from_millis(120)).is_err());
    assert!(wake_rx.recv_timeout(Duration::from_millis(120)).is_err());
    {
        let (lock, cv) = &*release;
        let mut flag = lock.lock().unwrap();
        *flag = true;
        cv.notify_all();
    }
    delete.join().unwrap().unwrap();
    assert!(matches!(
        spawn_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("spawn returned"),
        Err(HostError::Conflict(_)) | Err(HostError::NotFound)
    ));
    assert!(matches!(
        wake_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("wake returned"),
        Err(HostError::Conflict(_)) | Err(HostError::NotFound)
    ));
    spawn.join().unwrap();
    wake.join().unwrap();
    assert!(kernel.get_bot(&bot_id).unwrap().is_deleted());
    kernel.shutdown().unwrap();
}

#[test]
fn followup_schedule_callback_after_reregister_drops_stale_instance() {
    // INV-PLG-2: delayed plugin callback bound to an old instance does not fire
    // after unregister and same-id re-register.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let state = P1bState::new("probe");
    let kernel = assemble(
        &db,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![Arc::new(P1bFactory {
            state: state.clone(),
        })],
        vec![registration("probe")],
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let host = state.host.lock().unwrap().clone().expect("host");
    let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fired_clone = Arc::clone(&fired);
    let at = Timestamp::from_unix_millis(START_MS + 100);
    let _key = host
        .schedule_callback(
            at,
            Box::new(move || fired_clone.store(true, Ordering::SeqCst)),
        )
        .expect("schedule callback");
    kernel
        .unregister_bot_plugin(&bot_id, &PluginId::new("probe").unwrap())
        .unwrap();
    kernel
        .register_bot_plugin(&bot_id, registration("probe"))
        .unwrap();
    clock.set_ms(START_MS + 1000);
    kernel.notify_clock_changed();
    std::thread::sleep(Duration::from_millis(50));
    assert!(!fired.load(Ordering::SeqCst));
    kernel.shutdown().unwrap();
}

#[test]
fn inv_plg_8_ephemeral_registered_hooks_retire_runs_converge_and_mask_cleanup() {
    // INV-PLG-8 / INV-PLG-3 / INV-THR-4: plugin registered hooks on an ephemeral
    // thread receive cancel/converge/ThreadClosed cleanup even after the
    // directory node is removed.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let state = P1bState::new("probe");
    let kernel = assemble(
        &db,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![Arc::new(P1bFactory {
            state: state.clone(),
        })],
        vec![registration("probe")],
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let host = state.host.lock().unwrap().clone().expect("host");
    let ephemeral = host
        .spawn_task_thread(TaskSpec {
            bot_id,
            title: "ephemeral".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: agos_thread::Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                ..ForkOptions::default()
            },
        })
        .expect("spawn ephemeral");
    assert!(wait_log(
        &state,
        &format!("lifecycle:creating:{ephemeral}"),
        1
    ));
    host.retire_thread(&ephemeral).unwrap();
    assert!(wait_log(
        &state,
        &format!("hook:thread_closed:{ephemeral}"),
        1
    ));
    assert!(wait_log(&state, &format!("converge:{ephemeral}"), 1));
    assert!(wait_until(Duration::from_secs(5), || {
        state
            .logs
            .lock()
            .unwrap()
            .iter()
            .any(|entry| entry.starts_with(&format!("cancel_work:{ephemeral}:")))
    }));
    let logs = state.logs.lock().unwrap().clone();
    let cancel = logs
        .iter()
        .position(|entry| entry.starts_with(&format!("cancel_work:{ephemeral}:")))
        .unwrap();
    let closed = logs
        .iter()
        .position(|entry| entry == &format!("hook:thread_closed:{ephemeral}"))
        .unwrap();
    let converge = logs
        .iter()
        .position(|entry| entry == &format!("converge:{ephemeral}"))
        .unwrap();
    assert!(cancel < closed && closed < converge, "logs: {logs:?}");
    kernel.shutdown().unwrap();
}
