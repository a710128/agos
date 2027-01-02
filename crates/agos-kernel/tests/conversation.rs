#![allow(missing_docs)]
mod support;

use agos_domain::*;
use agos_kernel::*;
use agos_model::*;
use agos_thread::*;
use agos_tools::ToolRuntime;
use agos_tools::fakes::{FakeGate, register_fake_echo};
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::*;

struct RecordingDriver {
    inner: MockDriver,
    inputs: Mutex<Vec<ModelInput>>,
}

impl RecordingDriver {
    fn new(steps: Vec<MockStep>) -> Arc<Self> {
        Arc::new(Self {
            inner: MockDriver::new(MockScript::new(steps)),
            inputs: Mutex::new(Vec::new()),
        })
    }

    fn inputs(&self) -> Vec<ModelInput> {
        self.inputs.lock().unwrap().clone()
    }
}

impl ModelDriver for RecordingDriver {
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
fn inv_ker_4_tool_loop_dispatches_fake_tool_and_persists_result() {
    let clock = manual_clock();
    let ids = deterministic_ids();
    let driver = mock_driver(vec![
        script_tool_calls(vec![tool_delta(0, "fake_echo", "ping")]),
        script_response(&["done"]),
    ]);
    let observer = SettledObserver::new();
    let mut runtime = ToolRuntime::new();
    assert!(register_fake_echo(&mut runtime));
    let tools = Arc::new(runtime);
    let hooks = KernelHooks {
        tool_hooks: vec![Arc::clone(&tools) as Arc<dyn ToolSource>],
        lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..KernelHooks::default()
    };
    let kernel = assemble(
        new_memory_ports(
            Arc::clone(&driver),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        hooks,
    )
    .expect("assemble");
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread_id = kernel.create_thread(&bot_id, None, None).unwrap();
    let item = make_user_item(&*ids, &clock, "use tool", Delivery::Steer, true);
    kernel.send(&thread_id, item).unwrap();
    assert!(observer.wait_count(1, Duration::from_secs(5)));
    kernel.flush_storage().unwrap();
    let snapshot = kernel
        .thread_history(&bot_id, &thread_id, HistoryQuery::default())
        .unwrap();
    assert_eq!(snapshot.page.messages.len(), 4);
    let result_text = snapshot.page.messages[2]
        .content
        .iter()
        .find_map(|block| match block {
            ContentBlock::ToolResult { content, .. } => Some(content.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(result_text, "ping");
    let final_text: String = snapshot.page.messages[3]
        .content
        .iter()
        .filter_map(|block| block.text_content())
        .collect();
    assert_eq!(final_text, "done");
    assert!(snapshot.page.messages[2].content.iter().any(|block| {
        matches!(
            block,
            ContentBlock::ToolResult {
                is_error: false,
                ..
            }
        )
    }));
    kernel.shutdown().unwrap();
}

#[test]
fn same_step_tools_run_in_parallel_and_failure_does_not_crash_thread() {
    let clock = manual_clock();
    let ids = deterministic_ids();
    let driver = mock_driver(vec![
        script_tool_calls(vec![tool_delta(0, "gate", "a"), tool_delta(1, "gate", "b")]),
        script_response(&["finished"]),
    ]);
    let observer = SettledObserver::new();
    let gate = FakeGate::new();
    let mut runtime = ToolRuntime::new();
    assert!(gate.register(&mut runtime, "gate"));
    runtime.register(
        ToolSpec::new("bad", JsonValue::Null),
        Arc::new(|_, _| Err(ToolError::new("boom").with_code("boom"))),
    );
    let tools = Arc::new(runtime);
    let hooks = KernelHooks {
        tool_hooks: vec![Arc::clone(&tools) as Arc<dyn ToolSource>],
        lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..KernelHooks::default()
    };
    let kernel = assemble(
        new_memory_ports(
            Arc::clone(&driver),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        hooks,
    )
    .expect("assemble");
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread_id = kernel.create_thread(&bot_id, None, None).unwrap();
    let item = make_user_item(&*ids, &clock, "parallel", Delivery::Steer, true);
    kernel.send(&thread_id, item).unwrap();
    assert!(gate.wait_entered(2, Duration::from_secs(5)));
    assert!(gate.max_concurrent() >= 2);
    gate.release_all();
    assert!(observer.wait_count(1, Duration::from_secs(5)));
    let settled = observer.settled();
    assert_eq!(settled[0].outcome, TurnOutcome::Completed);

    // Tool failure is a normal error result, not a thread crash.
    let driver2 = mock_driver(vec![
        script_tool_calls(vec![tool_delta(0, "bad", "x")]),
        script_response(&["recovered"]),
    ]);
    let observer2 = SettledObserver::new();
    let kernel2 = assemble(
        new_memory_ports(
            Arc::clone(&driver2),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        KernelHooks {
            tool_hooks: vec![Arc::clone(&tools) as Arc<dyn ToolSource>],
            lifecycle_hooks: vec![Arc::clone(&observer2) as Arc<dyn LifecycleObserver>],
            ..KernelHooks::default()
        },
    )
    .expect("assemble2");
    let bot2 = kernel2.create_bot(None, None).unwrap();
    let thread2 = kernel2.create_thread(&bot2, None, None).unwrap();
    let item2 = make_user_item(&*ids, &clock, "fail tool", Delivery::Steer, true);
    kernel2.send(&thread2, item2).unwrap();
    assert!(observer2.wait_count(1, Duration::from_secs(5)));
    assert_eq!(observer2.settled()[0].outcome, TurnOutcome::Completed);
    assert_eq!(
        kernel2.get_thread(&thread2).unwrap().lifecycle,
        LifecycleState::Active
    );
    let snapshot2 = kernel2
        .thread_history(&bot2, &thread2, HistoryQuery::default())
        .unwrap();
    let tool_result = &snapshot2.page.messages[2];
    assert!(
        tool_result
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::ToolResult { is_error: true, .. }))
    );
    kernel.shutdown().unwrap();
    kernel2.shutdown().unwrap();
}

struct NamedSource {
    spec: ToolSpec,
    calls: Mutex<Vec<String>>,
    label: &'static str,
}

impl ToolSource for NamedSource {
    fn specs(&self, _ctx: &TaskContext) -> Vec<ToolSpec> {
        vec![self.spec.clone()]
    }

    fn start(&self, call: ToolCallRequest, ctx: &TaskContext) -> Result<ToolExecution, ToolError> {
        if !ctx.tool_policy.allows(&call.tool_name) {
            return Err(ToolError::new("tool not allowed").with_code("tool_not_allowed"));
        }
        self.calls
            .lock()
            .unwrap()
            .push(call.call_id.as_str().to_owned());
        Ok(ToolExecution::ok(format!("from-{}", self.label)))
    }
}

#[test]
fn inv_ker_4_single_owner_mapping_first_wins_and_policy_authorizes_dispatch() {
    let clock = manual_clock();
    let ids = deterministic_ids();
    let driver = RecordingDriver::new(vec![
        script_tool_calls(vec![
            tool_delta(0, "dup", "x"),
            tool_delta(1, "blocked", "y"),
        ]),
        script_response(&["ok"]),
        script_tool_calls(vec![tool_delta(0, "blocked", "y")]),
        script_response(&["after-policy"]),
    ]);
    let observer = SettledObserver::new();
    let first = Arc::new(NamedSource {
        spec: ToolSpec::new("dup", JsonValue::Null).with_description("first"),
        calls: Mutex::new(Vec::new()),
        label: "first",
    });
    let second = Arc::new(NamedSource {
        spec: ToolSpec::new("dup", JsonValue::Null).with_description("second"),
        calls: Mutex::new(Vec::new()),
        label: "second",
    });
    let extra = Arc::new(NamedSource {
        spec: ToolSpec::new("blocked", JsonValue::Null),
        calls: Mutex::new(Vec::new()),
        label: "extra",
    });
    let hooks = KernelHooks {
        tool_hooks: vec![
            Arc::clone(&first) as Arc<dyn ToolSource>,
            Arc::clone(&second) as Arc<dyn ToolSource>,
            Arc::clone(&extra) as Arc<dyn ToolSource>,
        ],
        lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..KernelHooks::default()
    };
    let kernel = assemble(
        new_memory_ports(
            Arc::clone(&driver) as Arc<dyn ModelDriver>,
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        hooks,
    )
    .expect("assemble");
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread_id = kernel.create_thread(&bot_id, None, None).unwrap();
    let item = make_user_item(&*ids, &clock, "go", Delivery::Steer, true);
    kernel.send(&thread_id, item).unwrap();
    assert!(observer.wait_count(1, Duration::from_secs(5)));
    let diagnostics = kernel.tool_diagnostics();
    assert!(diagnostics.iter().any(|entry| entry.contains("dup")));
    let inputs = driver.inputs();
    let tools = inputs[0].tools();
    assert_eq!(tools.len(), 2);
    let dup = tools.iter().find(|tool| tool.name() == "dup").unwrap();
    assert_eq!(dup.description(), Some("first"));
    assert_eq!(first.calls.lock().unwrap().len(), 1);
    assert!(second.calls.lock().unwrap().is_empty());
    assert_eq!(extra.calls.lock().unwrap().len(), 1);

    // Per-thread ToolPolicy authorizes dispatch only; visible tools stay identical.
    let allowed = BTreeSet::from([ToolName::new("dup")]);
    let fork_id = kernel
        .fork_thread(
            thread_id.clone(),
            ForkOptions {
                tool_policy: ToolPolicy::Allow(allowed),
                ..ForkOptions::default()
            },
        )
        .unwrap();
    let fork_item = make_user_item(&*ids, &clock, "fork", Delivery::Steer, true);
    kernel.send(&fork_id, fork_item).unwrap();
    assert!(observer.wait_count(2, Duration::from_secs(5)));
    let inputs = driver.inputs();
    let fork_tools = inputs.last().unwrap().tools();
    assert_eq!(fork_tools.len(), 2);
    let mut fork_tool_names: Vec<&str> = fork_tools.iter().map(|tool| tool.name()).collect();
    fork_tool_names.sort();
    assert_eq!(fork_tool_names, vec!["blocked", "dup"]);
    assert_eq!(extra.calls.lock().unwrap().len(), 1);
    let last_input = inputs.last().unwrap();
    assert!(
        last_input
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
                                    if payload.message.contains("allowed tools: dup")
                                        && payload.message.contains("forbidden tools: blocked")
                            )
                )
            })
    );
    let fork_history = kernel
        .thread_history(&bot_id, &fork_id, HistoryQuery::default())
        .unwrap();
    let last_result = fork_history
        .page
        .messages
        .iter()
        .rev()
        .find_map(|message| {
            message.content.iter().find_map(|block| match block {
                ContentBlock::ToolResult {
                    content, is_error, ..
                } => Some((content.clone(), *is_error)),
                _ => None,
            })
        })
        .unwrap();
    assert!(last_result.1);
    kernel.shutdown().unwrap();
}

#[test]
fn inv_ker_3_inv_thr_6_hook_registration_order_preserved() {
    // INV-KER-3: context/lifecycle/gate execution order equals registration order.
    let clock = manual_clock();
    let ids = deterministic_ids();
    let order = Arc::new(Mutex::new(Vec::<String>::new()));
    struct OrderedContext {
        name: &'static str,
        log: Arc<Mutex<Vec<String>>>,
    }
    impl ContextHook for OrderedContext {
        fn special_proposals(
            &self,
            _ctx: &WakeCtx,
            boundary: SpecialBoundary,
        ) -> Vec<SpecialBlockProposal> {
            if boundary != SpecialBoundary::FirstModelRequest {
                return Vec::new();
            }
            self.log.lock().unwrap().push(format!("ctx-{}", self.name));
            vec![SpecialBlockProposal::new(
                MessageSource::Memory,
                Provenance::Memory,
                SpecialPayload::MemoryContext(MemoryContextPayload {
                    body: self.name.to_owned(),
                }),
            )]
        }
    }
    struct OrderedLifecycle {
        name: &'static str,
        log: Arc<Mutex<Vec<String>>>,
    }
    impl LifecycleObserver for OrderedLifecycle {
        fn on_turn_settled(&self, _settled: &TurnSettled) {
            self.log.lock().unwrap().push(format!("life-{}", self.name));
        }
    }
    struct OrderedGate {
        name: &'static str,
        log: Arc<Mutex<Vec<String>>>,
    }
    impl PreResponseGate for OrderedGate {
        fn prepare_turn(&self, _ctx: &PreResponseCtx, _host: &dyn ThreadHost) -> GateDecision {
            self.log.lock().unwrap().push(format!("gate-{}", self.name));
            GateDecision::Proceed
        }
    }
    let driver = RecordingDriver::new(vec![script_response(&["ok"])]);
    let hooks = KernelHooks {
        context_hooks: vec![
            Arc::new(OrderedContext {
                name: "first",
                log: Arc::clone(&order),
            }),
            Arc::new(OrderedContext {
                name: "second",
                log: Arc::clone(&order),
            }),
        ],
        lifecycle_hooks: vec![
            Arc::new(OrderedLifecycle {
                name: "first",
                log: Arc::clone(&order),
            }),
            Arc::new(OrderedLifecycle {
                name: "second",
                log: Arc::clone(&order),
            }),
        ],
        pre_response_gates: vec![
            Arc::new(OrderedGate {
                name: "first",
                log: Arc::clone(&order),
            }),
            Arc::new(OrderedGate {
                name: "second",
                log: Arc::clone(&order),
            }),
        ],
        ..KernelHooks::default()
    };
    let kernel = assemble(
        new_memory_ports(
            Arc::clone(&driver) as Arc<dyn ModelDriver>,
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        hooks,
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread_id = kernel.create_thread(&bot_id, None, None).unwrap();
    let item = make_user_item(&*ids, &clock, "hello", Delivery::Steer, true);
    kernel.send(&thread_id, item).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        order
            .lock()
            .unwrap()
            .iter()
            .any(|entry| entry == "life-second")
    }));
    let observed = order.lock().unwrap().clone();
    let gates: Vec<&String> = observed.iter().filter(|e| e.starts_with("gate-")).collect();
    assert_eq!(gates, vec!["gate-first", "gate-second"]);
    let ctx: Vec<&String> = observed.iter().filter(|e| e.starts_with("ctx-")).collect();
    assert_eq!(ctx, vec!["ctx-first", "ctx-second"]);
    let life: Vec<&String> = observed.iter().filter(|e| e.starts_with("life-")).collect();
    assert_eq!(life, vec!["life-first", "life-second"]);
    let input = &driver.inputs()[0];
    let bodies: Vec<String> = input
        .messages()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::Special(special) if special.kind == SpecialKind::MemoryContext => {
                match &special.payload {
                    SpecialPayload::MemoryContext(payload) => Some(payload.body.clone()),
                    _ => None,
                }
            }
            _ => None,
        })
        .collect();
    assert_eq!(bodies, vec!["first".to_owned(), "second".to_owned()]);
    kernel.shutdown().unwrap();
}

#[test]
fn kernel_subscribe_thread_unsubscribe_controls_event_stream() {
    let clock = manual_clock();
    let ids = deterministic_ids();
    let driver = mock_driver(vec![script_response(&["ok"])]);
    let observer = SettledObserver::new();
    let kernel = assemble(
        new_memory_ports(
            Arc::clone(&driver),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        KernelHooks {
            lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
            ..KernelHooks::default()
        },
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread_id = kernel.create_thread(&bot_id, None, None).unwrap();
    let subscriber = RecordingSubscriber::new();
    let subscription = kernel
        .subscribe_thread(
            &thread_id,
            Arc::clone(&subscriber) as Arc<dyn ThreadSubscriber>,
        )
        .unwrap();
    let item = make_user_item(&*ids, &clock, "sub", Delivery::Steer, true);
    kernel.send(&thread_id, item).unwrap();
    assert!(observer.wait_count(1, Duration::from_secs(5)));
    assert!(wait_until(Duration::from_secs(5), || {
        subscriber
            .events()
            .iter()
            .any(|event| matches!(event.payload, EventPayload::ModelResponded(_)))
    }));
    let events = subscriber.events();
    assert!(
        events
            .iter()
            .any(|event| matches!(event.payload, EventPayload::InboxDelivered(_)))
    );
    assert!(
        events
            .iter()
            .any(|event| matches!(event.payload, EventPayload::ModelResponded(_)))
    );
    assert!(
        subscriber
            .batches
            .lock()
            .unwrap()
            .iter()
            .any(|batch| batch.is_pure_volatile())
    );
    assert!(
        kernel
            .unsubscribe_thread(&thread_id, &subscription)
            .unwrap()
    );
    assert!(!kernel.unsubscribe(&thread_id, &subscription).unwrap());
    kernel.shutdown().unwrap();
}
