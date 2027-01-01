#![allow(missing_docs)]

use agos_domain::{BotId, JobStatus, JobType, JsonValue, MessageId, ThreadId, ToolCallId, TurnId};
use agos_thread::{
    Durability, Ownership, ProjectionScope, TaskBudgets, TaskContext, ToolCallRequest, ToolError,
    ToolExecution, ToolName, ToolPolicy, ToolSource, ToolSpec, Waitability,
};
use agos_tools::{DispatchEnv, DispatchOptions, ToolCallContext, ToolInvoker, ToolRuntime};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

fn context(policy: ToolPolicy) -> TaskContext {
    TaskContext {
        bot_id: BotId::parse("bot_018f0000-0000-7000-8000-000000000000").unwrap(),
        thread_id: ThreadId::parse("thr_018f0000-0000-7000-8000-000000000000").unwrap(),
        base_priority: 128,
        durability: Durability::Durable,
        ownership: Ownership::BotRootDetached,
        tool_policy: policy,
        model_projection: ProjectionScope::Full,
        task_tag: None,
        budgets: TaskBudgets::default(),
        origin: agos_domain::ThreadOrigin::User,
    }
}

fn call(call_id: &str, name: &str, input: JsonValue) -> ToolCallRequest {
    let call_id = ToolCallId::parse(call_id).unwrap();
    ToolCallRequest {
        call_id: call_id.clone(),
        turn_id: TurnId::parse("turn_018f0000-0000-7000-8000-000000000000").unwrap(),
        reply_message_id: MessageId::parse("msg_018f0000-0000-7000-8000-000000000000").unwrap(),
        provider_call_id: None,
        tool_name: ToolName::new(name),
        input,
        idempotency_key: call_id.as_str().to_owned(),
        attempt: 1,
    }
}

fn schema_object() -> JsonValue {
    JsonValue::Object(BTreeMap::from([
        ("type".to_owned(), JsonValue::String("object".to_owned())),
        (
            "properties".to_owned(),
            JsonValue::Object(BTreeMap::from([
                (
                    "text".to_owned(),
                    JsonValue::Object(BTreeMap::from([(
                        "type".to_owned(),
                        JsonValue::String("string".to_owned()),
                    )])),
                ),
                (
                    "count".to_owned(),
                    JsonValue::Object(BTreeMap::from([(
                        "type".to_owned(),
                        JsonValue::String("integer".to_owned()),
                    )])),
                ),
            ])),
        ),
        (
            "required".to_owned(),
            JsonValue::Array(vec![JsonValue::String("text".to_owned())]),
        ),
        ("additionalProperties".to_owned(), JsonValue::Bool(false)),
    ]))
}

fn input(entries: &[(&str, JsonValue)]) -> JsonValue {
    JsonValue::Object(
        entries
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect(),
    )
}

#[test]
fn production_default_registry_is_empty_and_parameter_validation_is_stable() {
    let runtime = ToolRuntime::new();
    assert_eq!(runtime.tool_count(), 0);
    assert!(runtime.diagnostics().is_empty());
    let ctx = context(ToolPolicy::All);
    assert!(runtime.specs(&ctx).is_empty());

    let mut runtime = ToolRuntime::new();
    assert!(runtime.register(
        ToolSpec::new("echo", schema_object()),
        Arc::new(|_, _| Ok(ToolExecution::ok("ok")))
    ));
    let env = DispatchEnv::new();
    let ok = runtime
        .dispatch(
            call(
                "call_018f0000-0000-7000-8000-000000000001",
                "echo",
                input(&[("text", JsonValue::String("hi".to_owned()))]),
            ),
            &ctx,
            &env,
            DispatchOptions::default(),
        )
        .unwrap();
    assert!(!ok.is_error);

    let missing = runtime
        .dispatch(
            call(
                "call_018f0000-0000-7000-8000-000000000002",
                "echo",
                input(&[]),
            ),
            &ctx,
            &env,
            DispatchOptions::default(),
        )
        .unwrap_err();
    assert_eq!(missing.agos_code.as_deref(), Some("missing_argument"));

    let wrong = runtime
        .dispatch(
            call(
                "call_018f0000-0000-7000-8000-000000000003",
                "echo",
                input(&[("text", JsonValue::Integer(3))]),
            ),
            &ctx,
            &env,
            DispatchOptions::default(),
        )
        .unwrap_err();
    assert_eq!(wrong.agos_code.as_deref(), Some("invalid_argument_type"));

    let unknown = runtime
        .dispatch(
            call(
                "call_018f0000-0000-7000-8000-000000000004",
                "echo",
                input(&[
                    ("text", JsonValue::String("hi".to_owned())),
                    ("extra", JsonValue::Bool(true)),
                ]),
            ),
            &ctx,
            &env,
            DispatchOptions::default(),
        )
        .unwrap_err();
    assert_eq!(unknown.agos_code.as_deref(), Some("unknown_argument"));

    let not_allowed = runtime
        .dispatch(
            call(
                "call_018f0000-0000-7000-8000-000000000005",
                "echo",
                input(&[("text", JsonValue::String("hi".to_owned()))]),
            ),
            &context(ToolPolicy::None),
            &env,
            DispatchOptions::default(),
        )
        .unwrap_err();
    assert_eq!(not_allowed.agos_code.as_deref(), Some("tool_not_allowed"));

    let unknown_tool = runtime
        .dispatch(
            call(
                "call_018f0000-0000-7000-8000-000000000006",
                "missing_tool",
                JsonValue::Null,
            ),
            &ctx,
            &env,
            DispatchOptions::default(),
        )
        .unwrap_err();
    assert_eq!(unknown_tool.agos_code.as_deref(), Some("unknown_tool"));
}

#[test]
fn inv_ker_4_policy_specs_and_dispatch_share_the_single_owner_map() {
    // INV-KER-4: duplicate names keep the first owner with a diagnostic and
    // specs/dispatch filter through the same map and policy.
    let mut runtime = ToolRuntime::new();
    let first_calls = Arc::new(AtomicUsize::new(0));
    let first_calls_clone = Arc::clone(&first_calls);
    assert!(runtime.register(
        ToolSpec::new("tool_a", JsonValue::Null),
        Arc::new(move |_, _| {
            first_calls_clone.fetch_add(1, Ordering::SeqCst);
            Ok(ToolExecution::ok("first"))
        })
    ));
    assert!(!runtime.register(
        ToolSpec::new("tool_a", JsonValue::Null),
        Arc::new(|_, _| Ok(ToolExecution::ok("second")))
    ));
    assert!(runtime.register(
        ToolSpec::new("tool_b", JsonValue::Null),
        Arc::new(|_, _| Ok(ToolExecution::ok("b")))
    ));
    assert_eq!(runtime.diagnostics().len(), 1);
    assert!(runtime.diagnostics()[0].contains("tool_a"));

    let all = context(ToolPolicy::All);
    let names: Vec<String> = runtime
        .specs(&all)
        .into_iter()
        .map(|spec| spec.name.to_string())
        .collect();
    assert_eq!(names, vec!["tool_a", "tool_b"]);
    let env = DispatchEnv::new();
    let result = runtime
        .dispatch(
            call(
                "call_018f0000-0000-7000-8000-000000000011",
                "tool_a",
                JsonValue::Null,
            ),
            &all,
            &env,
            DispatchOptions::default(),
        )
        .unwrap();
    assert_eq!(result.content, "first");
    assert_eq!(first_calls.load(Ordering::SeqCst), 1);

    let allow_a = context(ToolPolicy::Allow(
        [ToolName::new("tool_a")].into_iter().collect(),
    ));
    assert_eq!(runtime.specs(&allow_a).len(), 1);
    assert!(
        runtime
            .dispatch(
                call(
                    "call_018f0000-0000-7000-8000-000000000012",
                    "tool_b",
                    JsonValue::Null,
                ),
                &allow_a,
                &env,
                DispatchOptions::default(),
            )
            .unwrap_err()
            .agos_code
            .as_deref()
            == Some("tool_not_allowed")
    );
    assert!(runtime.specs(&context(ToolPolicy::None)).is_empty());
}

struct PanicInvoker;
impl ToolInvoker for PanicInvoker {
    fn invoke(&self, _ctx: ToolCallContext) -> Result<ToolExecution, ToolError> {
        panic!("boom");
    }
}

struct WaitableInvoker {
    calls: Arc<AtomicUsize>,
}
impl ToolInvoker for WaitableInvoker {
    fn job_type(&self) -> Option<JobType> {
        Some(JobType::Shell)
    }

    fn invoke(&self, _ctx: ToolCallContext) -> Result<ToolExecution, ToolError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(ToolExecution::ok("ran"))
    }
}

struct UnmarkedInvoker;
impl ToolInvoker for UnmarkedInvoker {
    fn invoke(&self, _ctx: ToolCallContext) -> Result<ToolExecution, ToolError> {
        Ok(ToolExecution::ok("unmarked"))
    }
}

struct MarkedInvoker {
    job_type: JobType,
}
impl ToolInvoker for MarkedInvoker {
    fn job_type(&self) -> Option<JobType> {
        Some(self.job_type)
    }

    fn invoke(&self, _ctx: ToolCallContext) -> Result<ToolExecution, ToolError> {
        Ok(ToolExecution::ok("marked"))
    }
}

#[test]
fn panic_isolation_and_non_backgroundable_rejection() {
    let mut runtime = ToolRuntime::new();
    assert!(runtime.register_invoker(
        ToolSpec::new("panics", JsonValue::Null),
        Arc::new(PanicInvoker)
    ));
    let ctx = context(ToolPolicy::All);
    let env = DispatchEnv::new();
    let error = runtime
        .dispatch(
            call(
                "call_018f0000-0000-7000-8000-000000000021",
                "panics",
                JsonValue::Null,
            ),
            &ctx,
            &env,
            DispatchOptions::default(),
        )
        .unwrap_err();
    assert_eq!(error.agos_code.as_deref(), Some("tool_panic"));
    assert!(error.message.contains("panicked"));
    // Runtime still serves subsequent calls after a panic.
    assert!(runtime.tool_count() == 1);

    let calls = Arc::new(AtomicUsize::new(0));
    let spec = ToolSpec::new("ordinary", JsonValue::Null);
    assert!(runtime.register_invoker(
        spec.clone(),
        Arc::new(WaitableInvoker {
            calls: Arc::clone(&calls)
        })
    ));
    let error = runtime
        .dispatch(
            call(
                "call_018f0000-0000-7000-8000-000000000022",
                "ordinary",
                JsonValue::Null,
            ),
            &ctx,
            &env,
            DispatchOptions::background(),
        )
        .unwrap_err();
    assert_eq!(error.agos_code.as_deref(), Some("not_backgroundable"));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn inv_dom_4_waitability_is_current_registry_only_and_not_persisted() {
    // INV-DOM-4: waitability is a current-registry classification only; tool
    // call/job payloads carry no waitability field, and changing the current
    // classification updates specs without resetting the registry.
    let mut runtime = ToolRuntime::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut spec = ToolSpec::new("classifiable", JsonValue::Null);
    spec.waitability = Waitability::Waitable;
    assert!(runtime.register_invoker(
        spec,
        Arc::new(WaitableInvoker {
            calls: Arc::clone(&calls)
        })
    ));
    let name = ToolName::new("classifiable");
    assert_eq!(runtime.waitability(&name), Some(Waitability::Waitable));
    assert_eq!(
        runtime.spec(&name).unwrap().waitability,
        Waitability::Waitable
    );
    assert!(runtime.update_waitability(&name, Waitability::NonWaitable));
    let ctx = context(ToolPolicy::All);
    assert_eq!(
        runtime.spec(&name).unwrap().waitability,
        Waitability::NonWaitable
    );
    assert_eq!(runtime.waitability(&name), Some(Waitability::NonWaitable));
    assert_eq!(runtime.specs(&ctx).len(), 1);
    // A tool's JSON schema and events have no waitability field.
    assert!(runtime.spec(&name).unwrap().parameters == JsonValue::Null);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn waitable_tools_require_explicit_job_type_and_names_are_never_inferred() {
    let mut runtime = ToolRuntime::new();
    let mut waitable = ToolSpec::new("subagent_like", JsonValue::Null);
    waitable.waitability = Waitability::Waitable;
    assert!(!runtime.register_invoker(waitable.clone(), Arc::new(UnmarkedInvoker)));
    assert!(
        runtime
            .diagnostics()
            .last()
            .unwrap()
            .contains("explicit Job type")
    );
    assert_eq!(runtime.tool_count(), 0);
    let mut handler_spec = ToolSpec::new("handler_waitable", JsonValue::Null);
    handler_spec.waitability = Waitability::Waitable;
    assert!(!runtime.register(
        handler_spec,
        Arc::new(|_, _| Ok(ToolExecution::ok("legacy")))
    ));
    assert_eq!(runtime.tool_count(), 0);

    // Explicit registration metadata wins regardless of the tool name.
    assert!(runtime.register_waitable(waitable, Arc::new(UnmarkedInvoker), JobType::Shell));
    let mut capability_spec = ToolSpec::new("plain_name", JsonValue::Null);
    capability_spec.waitability = Waitability::Waitable;
    assert!(runtime.register_invoker(
        capability_spec,
        Arc::new(MarkedInvoker {
            job_type: JobType::Subagent
        })
    ));
    let ctx = context(ToolPolicy::All);
    let env = DispatchEnv::new();
    let first = runtime
        .dispatch(
            call(
                "call_018f0000-0000-7000-8000-000000000031",
                "subagent_like",
                JsonValue::Null,
            ),
            &ctx,
            &env,
            DispatchOptions::background(),
        )
        .unwrap();
    assert!(!first.is_error);
    let second = runtime
        .dispatch(
            call(
                "call_018f0000-0000-7000-8000-000000000032",
                "plain_name",
                JsonValue::Null,
            ),
            &ctx,
            &env,
            DispatchOptions::background(),
        )
        .unwrap();
    assert!(!second.is_error);
    assert!(matches!(
        runtime
            .engine()
            .wait_idle(std::time::Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
    let jobs = runtime.engine().jobs();
    let first_job = jobs
        .iter()
        .find(|job| job.job_id.as_str() == "call_018f0000-0000-7000-8000-000000000031")
        .unwrap();
    assert_eq!(first_job.job_type, JobType::Shell);
    assert_eq!(first_job.status, JobStatus::Completed);
    let second_job = jobs
        .iter()
        .find(|job| job.job_id.as_str() == "call_018f0000-0000-7000-8000-000000000032")
        .unwrap();
    assert_eq!(second_job.job_type, JobType::Subagent);
    assert_eq!(second_job.status, JobStatus::Completed);
}
