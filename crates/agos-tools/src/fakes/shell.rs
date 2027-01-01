//! Controllable fake shell backgroundable tool (`test-support` only).
//!
//! Spec: docs/architecture/tools.md

use crate::error;
use crate::runtime::{ToolCallContext, ToolInvoker, ToolRuntime};
use agos_domain::{JobType, JsonValue, ToolCallId};
use agos_thread::{ToolError, ToolExecution, ToolSpec, Waitability};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// Scripted action for one fake shell invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FakeShellAction {
    /// Complete successfully with optional output (defaults to command text).
    Complete {
        /// Optional output override.
        output: Option<String>,
    },
    /// Fail with an error code and message.
    Fail {
        /// Optional error code.
        code: Option<String>,
        /// Error message.
        message: String,
    },
    /// Block until released/failed/cancelled by the controller or Job cancellation.
    Block,
    /// Return a cancelled error.
    Cancel,
}

#[derive(Debug, Clone)]
struct ShellCall {
    command: String,
    action: FakeShellAction,
    cancel_requested: bool,
}

struct ShellState {
    entered: usize,
    active: usize,
    max_concurrent: usize,
    completed: usize,
    failed: usize,
    cancelled: usize,
    script: VecDeque<FakeShellAction>,
    calls: BTreeMap<ToolCallId, ShellCall>,
    order: Vec<ToolCallId>,
}

/// Controller and handler state for `fake_shell`.
pub struct FakeShell {
    state: Mutex<ShellState>,
    cv: Condvar,
}

impl std::fmt::Debug for FakeShell {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        f.debug_struct("FakeShell")
            .field("entered", &state.entered)
            .field("active", &state.active)
            .field("max_concurrent", &state.max_concurrent)
            .finish()
    }
}

fn shell_parameters() -> JsonValue {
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
                ("command".to_owned(), string),
                ("background".to_owned(), boolean),
            ])),
        ),
        ("additionalProperties".to_owned(), JsonValue::Bool(false)),
    ]))
}

fn command_from_input(input: &JsonValue) -> String {
    match input {
        JsonValue::Object(map) => match map.get("command") {
            Some(JsonValue::String(command)) => command.clone(),
            _ => String::new(),
        },
        JsonValue::String(command) => command.clone(),
        _ => String::new(),
    }
}

impl FakeShell {
    /// Construct a fresh fake shell controller.
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ShellState {
                entered: 0,
                active: 0,
                max_concurrent: 0,
                completed: 0,
                failed: 0,
                cancelled: 0,
                script: VecDeque::new(),
                calls: BTreeMap::new(),
                order: Vec::new(),
            }),
            cv: Condvar::new(),
        })
    }

    /// Queue one scripted action for the next invocation.
    pub fn schedule(&self, action: FakeShellAction) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.script.push_back(action);
    }

    /// Queue a success action.
    pub fn schedule_complete(&self, output: Option<String>) {
        self.schedule(FakeShellAction::Complete { output });
    }

    /// Queue a failure action.
    pub fn schedule_fail(&self, code: Option<&str>, message: impl Into<String>) {
        self.schedule(FakeShellAction::Fail {
            code: code.map(str::to_owned),
            message: message.into(),
        });
    }

    /// Queue a blocking action.
    pub fn schedule_block(&self) {
        self.schedule(FakeShellAction::Block);
    }

    /// Queue a cancellation action.
    pub fn schedule_cancel(&self) {
        self.schedule(FakeShellAction::Cancel);
    }

    /// Number of calls that entered the handler.
    pub fn entered_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entered
    }

    /// Current number of active calls.
    pub fn active_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .active
    }

    /// Maximum observed concurrency.
    pub fn max_concurrent(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .max_concurrent
    }

    /// Completed call count.
    pub fn completed_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .completed
    }

    /// Failed call count.
    pub fn failed_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .failed
    }

    /// Cancelled call count.
    pub fn cancelled_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .cancelled
    }

    /// Wait for at least `count` entries or timeout.
    pub fn wait_entered(&self, count: usize, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        while state.entered < count {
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

    /// Wait until at least `count` calls were cancelled or timeout.
    pub fn wait_cancelled(&self, count: usize, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        while state.cancelled < count {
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

    /// Wait until no call is active inside the fake shell or timeout.
    pub fn wait_idle(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        while state.active > 0 {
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

    fn next_blocked(state: &mut ShellState) -> Option<ToolCallId> {
        state.order.iter().find_map(|call_id| {
            state.calls.get(call_id).and_then(|call| {
                (call.action == FakeShellAction::Block && !call.cancel_requested)
                    .then(|| call_id.clone())
            })
        })
    }

    /// Complete the earliest blocked call with optional output.
    pub fn release_next(&self, output: Option<String>) -> bool {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(call_id) = Self::next_blocked(&mut state) else {
            return false;
        };
        if let Some(call) = state.calls.get_mut(&call_id) {
            call.action = FakeShellAction::Complete { output };
        }
        self.cv.notify_all();
        true
    }

    /// Fail the earliest blocked call.
    pub fn fail_next(&self, code: Option<&str>, message: impl Into<String>) -> bool {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(call_id) = Self::next_blocked(&mut state) else {
            return false;
        };
        if let Some(call) = state.calls.get_mut(&call_id) {
            call.action = FakeShellAction::Fail {
                code: code.map(str::to_owned),
                message: message.into(),
            };
        }
        self.cv.notify_all();
        true
    }

    /// Cancel the earliest blocked call.
    pub fn cancel_next(&self) -> bool {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(call_id) = Self::next_blocked(&mut state) else {
            return false;
        };
        if let Some(call) = state.calls.get_mut(&call_id) {
            call.action = FakeShellAction::Cancel;
        }
        self.cv.notify_all();
        true
    }

    /// Complete all blocked calls and release future blocks.
    pub fn release_all(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        for call_id in state.order.clone() {
            if let Some(call) = state.calls.get_mut(&call_id)
                && call.action == FakeShellAction::Block
            {
                call.action = FakeShellAction::Complete { output: None };
            }
        }
        self.cv.notify_all();
    }

    /// Cancel all blocked calls.
    pub fn cancel_all(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        for call_id in state.order.clone() {
            if let Some(call) = state.calls.get_mut(&call_id)
                && call.action == FakeShellAction::Block
            {
                call.action = FakeShellAction::Cancel;
            }
        }
        self.cv.notify_all();
    }

    /// Build a waitable fake shell spec with the given name.
    pub fn spec(&self, name: impl Into<String>) -> ToolSpec {
        ToolSpec::new(name.into(), shell_parameters())
            .with_description("Controllable fake shell")
            .with_waitability(Waitability::Waitable)
    }

    /// Register this fake shell in a runtime as a waitable Shell Job.
    pub fn register(self: &Arc<Self>, runtime: &mut ToolRuntime, name: impl Into<String>) -> bool {
        let spec = self.spec(name);
        let invoker = shell_invoker(Arc::clone(self));
        runtime.register_waitable(spec, invoker, JobType::Shell)
    }

    fn run_invocation(self: &Arc<Self>, ctx: ToolCallContext) -> Result<ToolExecution, ToolError> {
        let call_id = ctx.request.call_id.clone();
        let command = command_from_input(&ctx.request.input);
        let token = ctx.cancellation.clone();
        {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            state.entered += 1;
            state.active += 1;
            if state.active > state.max_concurrent {
                state.max_concurrent = state.active;
            }
            let action = state
                .script
                .pop_front()
                .unwrap_or(FakeShellAction::Complete { output: None });
            state.calls.insert(
                call_id.clone(),
                ShellCall {
                    command: command.clone(),
                    action,
                    cancel_requested: false,
                },
            );
            state.order.push(call_id.clone());
            self.cv.notify_all();
        }
        let shell = Arc::clone(self);
        let cancelled_call = call_id.clone();
        token.on_cancel(move || {
            let mut state = shell.state.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(call) = state.calls.get_mut(&cancelled_call) {
                call.cancel_requested = true;
            }
            shell.cv.notify_all();
        });
        let outcome = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            loop {
                let Some(call) = state.calls.get(&call_id) else {
                    break Err(ToolError::new("fake shell call vanished")
                        .with_code(error::FAKE_SHELL_FAILED));
                };
                let cancelled = call.cancel_requested || token.is_cancelled();
                if cancelled {
                    break Err(ToolError::new("fake shell cancelled").with_code(error::CANCELLED));
                }
                match &call.action {
                    FakeShellAction::Block => {
                        state = self.cv.wait(state).unwrap_or_else(PoisonError::into_inner);
                    }
                    FakeShellAction::Cancel => {
                        break Err(
                            ToolError::new("fake shell cancelled").with_code(error::CANCELLED)
                        );
                    }
                    FakeShellAction::Fail { code, message } => {
                        break Err(ToolError::new(message.clone()).with_code(
                            code.clone()
                                .unwrap_or_else(|| error::FAKE_SHELL_FAILED.to_owned()),
                        ));
                    }
                    FakeShellAction::Complete { output } => {
                        let text = output.clone().unwrap_or_else(|| call.command.clone());
                        break Ok(ToolExecution {
                            content: text.clone(),
                            result: Some(JsonValue::String(text)),
                            is_error: false,
                        });
                    }
                }
            }
        };
        {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            state.active = state.active.saturating_sub(1);
            match &outcome {
                Ok(_) => state.completed += 1,
                Err(error_value) if error_value.agos_code.as_deref() == Some(error::CANCELLED) => {
                    state.cancelled += 1;
                }
                Err(_) => state.failed += 1,
            }
            self.cv.notify_all();
        }
        outcome
    }
}

struct ShellInvoker {
    shell: Arc<FakeShell>,
}

impl ToolInvoker for ShellInvoker {
    fn job_type(&self) -> Option<JobType> {
        Some(JobType::Shell)
    }

    fn invoke(&self, ctx: ToolCallContext) -> Result<ToolExecution, ToolError> {
        self.shell.run_invocation(ctx)
    }
}

fn shell_invoker(shell: Arc<FakeShell>) -> Arc<dyn ToolInvoker> {
    Arc::new(ShellInvoker { shell })
}

/// Create and register a `fake_shell` in a runtime.
pub fn register_fake_shell(runtime: &mut ToolRuntime) -> Arc<FakeShell> {
    let shell = FakeShell::new();
    let _ = shell.register(runtime, "fake_shell");
    shell
}
