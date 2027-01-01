//! Controllable fake subagent tool (`test-support` only).
//!
//! Spec: docs/architecture/tools.md

use crate::engine::ToolEngine;
use crate::error;
use crate::runtime::{ToolCallContext, ToolInvoker, ToolPreparation, ToolRuntime};
use agos_domain::{JobType, JsonValue, ThreadId};
use agos_thread::{ToolError, ToolExecution, ToolSpec, Waitability};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// Scripted action for one fake subagent child.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FakeSubagentAction {
    /// Complete with output text.
    Complete(String),
    /// Fail with optional code and message.
    Fail {
        /// Optional code.
        code: Option<String>,
        /// Error message.
        message: String,
    },
    /// Block until the controller completes/fails/cancels the child.
    Block,
    /// Cancel the child.
    Cancel,
}

struct SubagentControlState {
    script: VecDeque<FakeSubagentAction>,
    pending_actions: BTreeMap<ThreadId, FakeSubagentAction>,
    children: Vec<ThreadId>,
}

/// Controller for `fake_subagent`.
pub struct FakeSubagent {
    state: Mutex<SubagentControlState>,
    cv: Condvar,
    engine: Mutex<Option<ToolEngine>>,
}

impl std::fmt::Debug for FakeSubagent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        f.debug_struct("FakeSubagent")
            .field("children", &state.children.len())
            .field("script", &state.script.len())
            .finish()
    }
}

fn subagent_parameters() -> JsonValue {
    let string = JsonValue::Object(BTreeMap::from([(
        "type".to_owned(),
        JsonValue::String("string".to_owned()),
    )]));
    let boolean = JsonValue::Object(BTreeMap::from([(
        "type".to_owned(),
        JsonValue::String("boolean".to_owned()),
    )]));
    JsonValue::Object(BTreeMap::from([
        ("type".to_owned(), JsonValue::String("object".to_owned())),
        (
            "properties".to_owned(),
            JsonValue::Object(BTreeMap::from([
                ("prompt".to_owned(), string),
                ("background".to_owned(), boolean),
            ])),
        ),
        ("additionalProperties".to_owned(), JsonValue::Bool(false)),
    ]))
}

impl FakeSubagent {
    /// Construct a fresh fake subagent controller.
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(SubagentControlState {
                script: VecDeque::new(),
                pending_actions: BTreeMap::new(),
                children: Vec::new(),
            }),
            cv: Condvar::new(),
            engine: Mutex::new(None),
        })
    }

    /// Queue one scripted action for the next child invocation.
    pub fn schedule(&self, action: FakeSubagentAction) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.script.push_back(action);
    }

    /// Queue a completion action.
    pub fn schedule_complete(&self, output: impl Into<String>) {
        self.schedule(FakeSubagentAction::Complete(output.into()));
    }

    /// Queue a failure action.
    pub fn schedule_fail(&self, code: Option<&str>, message: impl Into<String>) {
        self.schedule(FakeSubagentAction::Fail {
            code: code.map(str::to_owned),
            message: message.into(),
        });
    }

    /// Queue a blocking action.
    pub fn schedule_block(&self) {
        self.schedule(FakeSubagentAction::Block);
    }

    /// Queue a cancellation action.
    pub fn schedule_cancel(&self) {
        self.schedule(FakeSubagentAction::Cancel);
    }

    /// Bound engine handle, if registered.
    pub fn engine(&self) -> Option<ToolEngine> {
        self.engine
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn require_engine(&self) -> Result<ToolEngine, ToolError> {
        self.engine().ok_or_else(|| {
            ToolError::new("fake subagent is not registered with a runtime")
                .with_code(error::SUBAGENT_UNAVAILABLE)
        })
    }

    /// Child thread ids created so far.
    pub fn child_ids(&self) -> Vec<ThreadId> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .children
            .clone()
    }

    /// Wait until at least `count` children were created or timeout.
    pub fn wait_children(&self, count: usize, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        while state.children.len() < count {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (guard, _) = self
                .cv
                .wait_timeout(state, remaining)
                .unwrap_or_else(PoisonError::into_inner);
            state = guard;
        }
        true
    }

    /// Complete one child with output text.
    pub fn complete(&self, child_thread_id: &ThreadId, output: &str) -> bool {
        match self.require_engine() {
            Ok(engine) => engine.complete_subagent(child_thread_id, output),
            Err(_) => false,
        }
    }

    /// Fail one child.
    pub fn fail(&self, child_thread_id: &ThreadId, code: Option<&str>, message: &str) -> bool {
        match self.require_engine() {
            Ok(engine) => engine.fail_subagent(child_thread_id, code, message),
            Err(_) => false,
        }
    }

    /// Cancel one child and its Job.
    pub fn cancel(&self, child_thread_id: &ThreadId, reason: &str) -> bool {
        match self.require_engine() {
            Ok(engine) => engine.cancel_subagent(child_thread_id, reason),
            Err(_) => false,
        }
    }

    /// Build a waitable fake subagent spec with the given name.
    pub fn spec(&self, name: impl Into<String>) -> ToolSpec {
        ToolSpec::new(name.into(), subagent_parameters())
            .with_description("Controllable fake subagent")
            .with_waitability(Waitability::Waitable)
    }

    /// Register this fake subagent in a runtime.
    pub fn register(self: &Arc<Self>, runtime: &mut ToolRuntime, name: impl Into<String>) -> bool {
        *self.engine.lock().unwrap_or_else(PoisonError::into_inner) = Some(runtime.engine());
        let spec = self.spec(name);
        let invoker = fake_subagent_invoker(Arc::clone(self));
        runtime.register_waitable(spec, invoker, JobType::Subagent)
    }

    fn prepare_invocation(
        self: &Arc<Self>,
        ctx: &ToolCallContext,
    ) -> Result<ToolPreparation, ToolError> {
        let engine = self.require_engine()?;
        let child = ctx.next_thread_id();
        let job_id = ctx
            .job_id
            .clone()
            .unwrap_or_else(|| ctx.request.call_id.clone());
        engine.register_subagent_child(
            ctx.task.thread_id.clone(),
            ctx.task.bot_id.clone(),
            child.clone(),
            job_id,
        )?;
        {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let action = state
                .script
                .pop_front()
                .unwrap_or(FakeSubagentAction::Block);
            state.pending_actions.insert(child.clone(), action);
            state.children.push(child.clone());
            self.cv.notify_all();
        }
        Ok(ToolPreparation {
            child_thread_id: Some(child),
            job_type: Some(JobType::Subagent),
        })
    }
}

struct FakeSubagentInvoker {
    controller: Arc<FakeSubagent>,
}

impl ToolInvoker for FakeSubagentInvoker {
    fn job_type(&self) -> Option<JobType> {
        Some(JobType::Subagent)
    }

    fn prepare(&self, ctx: &ToolCallContext) -> Result<ToolPreparation, ToolError> {
        self.controller.prepare_invocation(ctx)
    }

    fn invoke(&self, ctx: ToolCallContext) -> Result<ToolExecution, ToolError> {
        let engine = self.controller.require_engine()?;
        let child = ctx.child_thread_id().ok_or_else(|| {
            ToolError::new("fake subagent child was not bound to the job")
                .with_code(error::SUBAGENT_UNAVAILABLE)
        })?;
        let action = self
            .controller
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pending_actions
            .remove(&child)
            .unwrap_or(FakeSubagentAction::Block);
        match action {
            FakeSubagentAction::Block => {
                engine.wait_subagent_for_handler(&child, &ctx.cancellation)
            }
            FakeSubagentAction::Complete(output) => {
                engine.complete_subagent_child(
                    &child,
                    crate::engine::SubagentOutcome::Completed {
                        output: output.clone(),
                        result: None,
                    },
                );
                Ok(ToolExecution {
                    content: output.clone(),
                    result: Some(JsonValue::String(output)),
                    is_error: false,
                })
            }
            FakeSubagentAction::Fail { code, message } => {
                let mut tool_error = ToolError::new(message);
                tool_error =
                    tool_error.with_code(code.unwrap_or_else(|| error::SUBAGENT_FAILED.to_owned()));
                let _ = engine.complete_subagent_child(
                    &child,
                    crate::engine::SubagentOutcome::Failed {
                        error: tool_error.clone(),
                    },
                );
                Err(tool_error)
            }
            FakeSubagentAction::Cancel => {
                let _ = engine.cancel_subagent(&child, "cancelled by script");
                Err(ToolError::new("subagent cancelled").with_code(error::CANCELLED))
            }
        }
    }
}

fn fake_subagent_invoker(controller: Arc<FakeSubagent>) -> Arc<dyn ToolInvoker> {
    Arc::new(FakeSubagentInvoker { controller })
}

/// Create and register `fake_subagent` in a runtime.
pub fn register_fake_subagent(runtime: &mut ToolRuntime) -> Arc<FakeSubagent> {
    let controller = FakeSubagent::new();
    let _ = controller.register(runtime, "fake_subagent");
    controller
}
