#![allow(missing_docs)]
mod s5b1_common;

use agos_domain::*;
use agos_kernel::{Kernel, KernelHooks, KernelPorts};
use agos_model::ModelDriver;
use agos_runtime_host::{HostClock, ManualClock};
use agos_storage::{Storage, StorageOptions};
use agos_thread::{
    ContextHook, ForkOptions, IdleStatus, SpecialBlockProposal, SpecialBoundary, TaskContext,
    WakeCtx,
};
use s5b1_common::*;
use std::sync::{Arc, Mutex};

struct GenericHook;

impl ContextHook for GenericHook {
    fn initial_hook_state(&self, _ctx: &TaskContext) -> Vec<HookStateEntry> {
        let fake_trigger = MessageId::parse("msg_01800000-0000-7000-8000-0000000000a1").unwrap();
        let fake_message = MessageId::parse("msg_01800000-0000-7000-8000-0000000000a2").unwrap();
        vec![
            HookStateEntry::new(HookStateScope::Thread, "ext.counter", JsonValue::Integer(0))
                .expect("thread init state"),
            HookStateEntry::new(
                HookStateScope::RootTurn {
                    trigger_message_id: fake_trigger,
                },
                "ext.bad",
                JsonValue::Integer(1),
            )
            .expect("non-thread init state"),
            HookStateEntry::new(
                HookStateScope::Message {
                    message_id: fake_message,
                },
                "ext.bad",
                JsonValue::Integer(1),
            )
            .expect("non-thread init state"),
        ]
    }

    fn special_proposals(
        &self,
        ctx: &WakeCtx,
        boundary: SpecialBoundary,
    ) -> Vec<SpecialBlockProposal> {
        if boundary != SpecialBoundary::FirstModelRequest {
            return Vec::new();
        }
        if ctx
            .hook_state
            .root_value(&ctx.root.trigger_message_id, "ext.processed")
            .is_some()
        {
            return Vec::new();
        }
        let count = match ctx.hook_state.thread_value("ext.counter") {
            Some(JsonValue::Integer(value)) => *value,
            _ => 0,
        };
        let payload = SpecialPayload::SubagentPrompt(SubagentPromptPayload {
            prompt: format!("generic proposal {}", ctx.trigger_message_id.as_str()),
            parent_thread_id: ctx.thread_id.clone(),
            description: None,
        });
        let mut proposal =
            SpecialBlockProposal::new(MessageSource::System, Provenance::System, payload);
        proposal = proposal.with_state_update(
            HookStateEntry::new(
                HookStateScope::Thread,
                "ext.counter",
                JsonValue::Integer(count + 1),
            )
            .expect("thread state"),
        );
        proposal = proposal.with_state_update(
            HookStateEntry::new(
                HookStateScope::RootTurn {
                    trigger_message_id: ctx.root.trigger_message_id.clone(),
                },
                "ext.processed",
                JsonValue::String("done".to_owned()),
            )
            .expect("root state"),
        );
        proposal = proposal.with_state_update(
            HookStateEntry::new(
                HookStateScope::Message {
                    message_id: ctx.trigger_message_id.clone(),
                },
                "ext.message",
                JsonValue::String("done".to_owned()),
            )
            .expect("message state"),
        );
        vec![proposal]
    }
}

struct BatchSubscriber {
    batches: Mutex<Vec<ThreadEventBatch>>,
}

impl ThreadSubscriber for BatchSubscriber {
    fn on_batch_published(&self, batch: &ThreadEventBatch) {
        self.batches.lock().unwrap().push(batch.clone());
    }
    fn on_delivery(&self, _delivery: &ThreadEventDelivery) {}
}

fn assemble(
    home: &TempHome,
    driver: Arc<dyn ModelDriver>,
    clock: &Arc<ManualClock>,
    ids: &Arc<DeterministicIdGenerator>,
) -> Kernel {
    let storage = Storage::open_with_options(
        home.db_path(),
        StorageOptions {
            queue_capacity: 4096,
            manual_writer: false,
        },
    )
    .expect("open storage");
    let clock_trait: Arc<dyn HostClock> = Arc::clone(clock) as Arc<dyn HostClock>;
    let ids_trait: Arc<dyn IdGenerator> = Arc::clone(ids) as Arc<dyn IdGenerator>;
    let ports = KernelPorts::new(storage, driver, clock_trait, ids_trait, default_runtime());
    let hooks =
        KernelHooks::new().with_context_hooks([Arc::new(GenericHook) as Arc<dyn ContextHook>]);
    Kernel::assemble(ports, hooks).expect("assemble kernel")
}

fn prompt_blocks(messages: &[Message]) -> usize {
    messages
        .iter()
        .flat_map(|message| message.content.iter())
        .filter(|block| {
            matches!(
                block,
                ContentBlock::Special(special)
                    if special.kind == SpecialKind::SubagentPrompt
            )
        })
        .count()
}

#[test]
fn inv_thr_10_inv_pers_12_generic_hook_state_block_batch_reentry_fork_restore() {
    // INV-THR-10 / INV-PERS-12: a generic extension uses Thread/RootTurn/Message
    // scoped HookState; block+state commit atomically, re-entry skips, fork
    // inherits only Thread scope, and restart restores all scopes.
    let home = TempHome::new();
    let clock = Arc::new(ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let item_ids = Arc::new(DeterministicIdGenerator::new(START_MS + 10));
    let bot_id = predicted_bot(&ids);
    let main = RoutingDriver::new("main");
    main.push_main(TestReply::Text("reply-one".to_owned()));
    main.push_main(TestReply::Text("reply-fork".to_owned()));
    main.push_main(TestReply::Text("reply-two".to_owned()));
    let kernel = assemble(
        &home,
        Arc::clone(&main) as Arc<dyn ModelDriver>,
        &clock,
        &ids,
    );
    kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("generic".to_owned()), None)
        .unwrap();
    let handle = kernel.thread_handle(&thread).unwrap();
    assert_eq!(
        handle.thread_hook_state_value("ext.counter"),
        Some(JsonValue::Integer(0)),
        "ThreadInit applies Thread-scope state only"
    );
    assert_eq!(
        handle.thread_hook_state_value("ext.bad"),
        None,
        "RootTurn/Message scope init entries are rejected"
    );

    let subscriber = Arc::new(BatchSubscriber {
        batches: Mutex::new(Vec::new()),
    });
    kernel
        .subscribe_thread(
            &thread,
            Arc::clone(&subscriber) as Arc<dyn ThreadSubscriber>,
        )
        .unwrap();
    let item1 = make_item(&*item_ids, &clock, "first root");
    kernel.send(&thread, item1.clone()).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "reply-one"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(
        handle.thread_hook_state_value("ext.counter"),
        Some(JsonValue::Integer(1))
    );
    assert_eq!(
        handle.hook_state_value(
            &HookStateScope::RootTurn {
                trigger_message_id: item1.id.clone(),
            },
            "ext.processed"
        ),
        Some(JsonValue::String("done".to_owned()))
    );
    assert_eq!(
        handle.hook_state_value(
            &HookStateScope::Message {
                message_id: item1.id.clone(),
            },
            "ext.message"
        ),
        Some(JsonValue::String("done".to_owned()))
    );
    let messages = handle.logical_messages();
    assert_eq!(prompt_blocks(&messages), 1);
    for message in &messages {
        if message
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::Special(_)))
        {
            assert!(message.metadata.is_none());
        }
    }
    // Block and all three state updates are in one durable batch.
    let batches = subscriber.batches.lock().unwrap().clone();
    let state_batch = batches
        .iter()
        .find(|batch| {
            batch.events.iter().any(|event| {
                matches!(
                    &event.payload,
                    EventPayload::MessageAppended(message)
                        if message.content.iter().any(|block| matches!(
                            block,
                            ContentBlock::Special(special)
                                if special.kind == SpecialKind::SubagentPrompt
                        ))
                )
            })
        })
        .expect("block batch");
    assert!(state_batch.events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::ThreadHookStateUpdated(payload)
            if payload.scope == HookStateScope::Thread
                && payload.key == "ext.counter"
                && payload.value == JsonValue::Integer(1)
    )));
    assert!(state_batch.events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::ThreadHookStateUpdated(payload)
            if payload.scope
                == (HookStateScope::RootTurn {
                    trigger_message_id: item1.id.clone()
                })
                && payload.key == "ext.processed"
    )));
    assert!(state_batch.events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::ThreadHookStateUpdated(payload)
            if payload.scope
                == (HookStateScope::Message {
                    message_id: item1.id.clone()
                })
                && payload.key == "ext.message"
    )));
    // Internal hook state never leaks into model input.
    let normalized = main.inputs("main")[0].normalized_json().to_string();
    assert!(!normalized.contains("ext.counter"));
    assert!(!normalized.contains("ext.processed"));
    assert!(!normalized.contains("ext.message"));
    assert!(!normalized.contains("hook_state"));

    // Fork inherits Thread scope only (RootTurn/Message state is not copied).
    let fork = kernel
        .fork_thread(thread.clone(), ForkOptions::default())
        .unwrap();
    let fork_handle = kernel.thread_handle(&fork).unwrap();
    assert_eq!(
        fork_handle.thread_hook_state_value("ext.counter"),
        Some(JsonValue::Integer(1))
    );
    assert_eq!(
        fork_handle.hook_state_value(
            &HookStateScope::RootTurn {
                trigger_message_id: item1.id.clone(),
            },
            "ext.processed"
        ),
        None
    );
    assert_eq!(
        fork_handle.hook_state_value(
            &HookStateScope::Message {
                message_id: item1.id.clone(),
            },
            "ext.message"
        ),
        None
    );
    let fork_item = make_item(&*item_ids, &clock, "fork root");
    kernel.send(&fork, fork_item.clone()).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &fork, "reply-fork"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(
        fork_handle.thread_hook_state_value("ext.counter"),
        Some(JsonValue::Integer(2))
    );
    assert_eq!(
        handle.thread_hook_state_value("ext.counter"),
        Some(JsonValue::Integer(1)),
        "fork updates its own Thread-scope state only"
    );
    assert_eq!(prompt_blocks(&fork_handle.logical_messages()), 2);

    // Next root turn on source re-evaluates Thread state but processes each root once.
    let item2 = make_item(&*item_ids, &clock, "second root");
    kernel.send(&thread, item2.clone()).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "reply-two"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(
        handle.thread_hook_state_value("ext.counter"),
        Some(JsonValue::Integer(2))
    );
    assert_eq!(prompt_blocks(&handle.logical_messages()), 2);

    // Restart restores all scopes for each thread; no duplicate blocks.
    kernel.shutdown().unwrap();
    let main2 = RoutingDriver::new("main2");
    let kernel2 = assemble(
        &home,
        Arc::clone(&main2) as Arc<dyn ModelDriver>,
        &clock,
        &ids,
    );
    let restored = kernel2.thread_handle(&thread).unwrap();
    assert_eq!(
        restored.thread_hook_state_value("ext.counter"),
        Some(JsonValue::Integer(2))
    );
    assert_eq!(
        restored.hook_state_value(
            &HookStateScope::RootTurn {
                trigger_message_id: item1.id.clone(),
            },
            "ext.processed"
        ),
        Some(JsonValue::String("done".to_owned()))
    );
    assert_eq!(
        restored.hook_state_value(
            &HookStateScope::RootTurn {
                trigger_message_id: item2.id.clone(),
            },
            "ext.processed"
        ),
        Some(JsonValue::String("done".to_owned()))
    );
    assert_eq!(
        restored.hook_state_value(
            &HookStateScope::Message {
                message_id: item2.id.clone(),
            },
            "ext.message"
        ),
        Some(JsonValue::String("done".to_owned()))
    );
    assert_eq!(prompt_blocks(&restored.logical_messages()), 2);
    let restored_fork = kernel2.thread_handle(&fork).unwrap();
    assert_eq!(
        restored_fork.thread_hook_state_value("ext.counter"),
        Some(JsonValue::Integer(2))
    );
    assert_eq!(
        restored_fork.hook_state_value(
            &HookStateScope::RootTurn {
                trigger_message_id: fork_item.id.clone(),
            },
            "ext.processed"
        ),
        Some(JsonValue::String("done".to_owned()))
    );
    assert_eq!(prompt_blocks(&restored_fork.logical_messages()), 2);
    kernel2.shutdown().unwrap();
}

#[test]
fn inv_thr_10_generic_hook_reentry_skips_block_using_root_state() {
    // INV-THR-10: same-root re-entry sees persisted RootTurn HookState and
    // returns no duplicate block or state update.
    let hook = GenericHook;
    let bot_id = BotId::parse("bot_018f0000-0000-7000-8000-000000000040").unwrap();
    let thread_id = ThreadId::parse("thr_018f0000-0000-7000-8000-000000000040").unwrap();
    let trigger = MessageId::parse("msg_018f0000-0000-7000-8000-000000000040").unwrap();
    let task_context = TaskContext {
        bot_id: bot_id.clone(),
        thread_id: thread_id.clone(),
        origin: ThreadOrigin::User,
        base_priority: 128,
        durability: agos_thread::Durability::Durable,
        ownership: agos_thread::Ownership::BotRootDetached,
        tool_policy: agos_thread::ToolPolicy::All,
        task_tag: None,
        budgets: agos_thread::TaskBudgets::default(),
    };
    let make_ctx = |hook_state: HookStateSnapshot| WakeCtx {
        bot_id: bot_id.clone(),
        thread_id: thread_id.clone(),
        root: RootTurnKey {
            thread_id: thread_id.clone(),
            trigger_message_id: trigger.clone(),
        },
        trigger_message_id: trigger.clone(),
        task_tag: None,
        task_context: task_context.clone(),
        history: LogicalHistory::from_head(None),
        delivered_message_ids: Vec::new(),
        hook_state,
    };
    let first = hook.special_proposals(
        &make_ctx(HookStateSnapshot::new()),
        SpecialBoundary::FirstModelRequest,
    );
    assert_eq!(first.len(), 1);
    assert!(first[0].payload.is_some());
    assert_eq!(first[0].state_updates.len(), 3);
    let mut state = HookStateSnapshot::new();
    for entry in &first[0].state_updates {
        state.insert_entry(entry.clone());
    }
    assert!(
        hook.special_proposals(&make_ctx(state), SpecialBoundary::FirstModelRequest)
            .is_empty()
    );
}
