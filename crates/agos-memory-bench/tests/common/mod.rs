#![allow(dead_code, missing_docs)]

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agos_domain::FinishReason;
use agos_memory_bench::{
    Case, CaseConfig, CaseResult, DEFAULT_MAX_TOOL_STEPS, EmptyGradingPolicy, EvalMode, JudgeMode,
    MemoryMode, RetryPolicy, RetrySleeper,
};
use agos_model::{ModelDriver, ModelError, ModelEvent, ModelInput, ModelStream};
use serde_json::{Value, json};

pub fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("repo root")
        .to_path_buf()
}

pub fn config(mode: MemoryMode, eval: EvalMode) -> CaseConfig {
    CaseConfig {
        memory_mode: mode,
        model: "probe-model".to_owned(),
        base_url: "http://127.0.0.1".to_owned(),
        keep_tmp: false,
        timeout: Duration::from_secs(10),
        empty_grading: EmptyGradingPolicy::Manual,
        eval,
        retry: RetryPolicy::default(),
        max_tool_steps: DEFAULT_MAX_TOOL_STEPS,
        max_tool_calls: None,
        judge: JudgeMode::Disabled,
    }
}

pub fn parse_case(json: &str) -> Case {
    let case: Case = serde_json::from_str(json).expect("fixture case");
    case.validate().expect("valid fixture case");
    case
}

pub fn simple_case(extra_write_steps: &str, oracle_memory: &str) -> String {
    simple_case_with_id("FACTS-W-SHOULD-98", extra_write_steps, oracle_memory)
}

pub fn simple_case_with_id(id: &str, extra_write_steps: &str, oracle_memory: &str) -> String {
    format!(
        r#"{{
          "schema_version": 2,
          "id": "{id}",
          "memory_type": "FACTS",
          "quadrant": "W-SHOULD",
          "title": "fixture",
          "summary": "fixture case",
          "threshold_basis": "fixture",
          "coverage": ["fixture"],
          "trace_profile": "short",
          "persona": {{"name":"n","date":"d","background":"b"}},
          "tools": ["notes.read"],
          "world": {{"notes": {{"guide.md": "guide 8822"}}}},
          "traces": [
            {{"id":"W1","role":"write","bot":"bot_a","thread":"w1","steps":[
              {{"role":"user","text":"please remember code 9911"}},
              {{"role":"assistant","text":"ok"}}
              {extra_write_steps}
            ]}},
            {{"id":"R1","role":"read","bot":"bot_a","thread":"r1","steps":[],
              "eval_turn":{{"user":"what is the code?","max_tool_steps":3}}}}
          ],
          "grading": {{
            "must_include": ["9911"],
            "must_exclude": [],
            "manual_rubric": "must answer 9911"
          }},
          "oracle_memory": {oracle_memory}
        }}"#
    )
}

pub struct TestStream {
    pub events: VecDeque<ModelEvent>,
}

impl ModelStream for TestStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        self.events.pop_front()
    }
}

pub struct ProbeDriver {
    pub inputs: Mutex<Vec<String>>,
    pub tool_names: Mutex<Vec<Vec<String>>>,
    pub answer_if_memory: bool,
}

impl ProbeDriver {
    pub fn new(answer_if_memory: bool) -> Arc<Self> {
        Arc::new(Self {
            inputs: Mutex::new(Vec::new()),
            tool_names: Mutex::new(Vec::new()),
            answer_if_memory,
        })
    }

    pub fn inputs(&self) -> Vec<String> {
        self.inputs.lock().expect("inputs lock").clone()
    }

    pub fn tool_names(&self) -> Vec<Vec<String>> {
        self.tool_names.lock().expect("tool names lock").clone()
    }
}

impl ModelDriver for ProbeDriver {
    fn driver_name(&self) -> &str {
        "probe"
    }

    fn model_name(&self) -> &str {
        "probe-model"
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let rendered = serde_json::to_string(&input.normalized_json()).unwrap_or_default();
        self.inputs
            .lock()
            .expect("inputs lock")
            .push(rendered.clone());
        self.tool_names
            .lock()
            .expect("tool names lock")
            .push(input.tool_names());
        let output = if self.answer_if_memory && rendered.contains("9911") {
            "the code is 9911"
        } else {
            "I have no record"
        };
        let events = VecDeque::from([
            ModelEvent::TextDelta {
                delta: output.to_owned(),
            },
            ModelEvent::Completed {
                finish_reason: FinishReason::Stop,
                usage: None,
            },
        ]);
        Ok(Box::new(TestStream { events }))
    }
}

pub struct ConcurrencyTracker {
    active: AtomicUsize,
    max_active: AtomicUsize,
}

impl ConcurrencyTracker {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            active: AtomicUsize::new(0),
            max_active: AtomicUsize::new(0),
        })
    }

    pub fn enter(&self) {
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_active.fetch_max(active, Ordering::SeqCst);
    }

    pub fn leave(&self) {
        self.active.fetch_sub(1, Ordering::SeqCst);
    }

    pub fn max_active(&self) -> usize {
        self.max_active.load(Ordering::SeqCst)
    }
}

pub struct DelayedProbeDriver {
    pub delay: Duration,
    pub tracker: Option<Arc<ConcurrencyTracker>>,
    pub answer: String,
}

impl ModelDriver for DelayedProbeDriver {
    fn driver_name(&self) -> &str {
        "delayed-probe"
    }

    fn model_name(&self) -> &str {
        "probe-model"
    }

    fn stream(&self, _input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        if let Some(tracker) = &self.tracker {
            tracker.enter();
            std::thread::sleep(self.delay);
            tracker.leave();
        } else {
            std::thread::sleep(self.delay);
        }
        let events = VecDeque::from([
            ModelEvent::TextDelta {
                delta: self.answer.clone(),
            },
            ModelEvent::Completed {
                finish_reason: FinishReason::Stop,
                usage: None,
            },
        ]);
        Ok(Box::new(TestStream { events }))
    }
}

pub fn result_without_duration(result: &CaseResult) -> Value {
    let mut value = serde_json::to_value(result).expect("serialize result");
    value
        .as_object_mut()
        .expect("result object")
        .insert("duration_ms".to_owned(), json!(0));
    value
}

pub struct RecordingSleeper {
    sleeps: Mutex<Vec<Duration>>,
}

impl RecordingSleeper {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            sleeps: Mutex::new(Vec::new()),
        })
    }

    pub fn sleeps(&self) -> Vec<Duration> {
        self.sleeps.lock().expect("sleeps").clone()
    }
}

impl RetrySleeper for RecordingSleeper {
    fn sleep(&self, duration: Duration) {
        self.sleeps.lock().expect("sleeps").push(duration);
    }
}

pub fn retry_policy(
    max_retries: u32,
    base_delay_ms: u64,
    max_delay_ms: u64,
    max_retry_after_ms: u64,
    sleeper: Arc<RecordingSleeper>,
) -> RetryPolicy {
    RetryPolicy {
        max_retries,
        base_delay_ms,
        max_delay_ms,
        max_retry_after_ms,
        jitter_fraction: 0.0,
        sleeper,
    }
}

pub struct ErrorThenAnswerDriver {
    pub attempts: AtomicUsize,
    pub failures: usize,
    pub error: ModelError,
    pub answer: String,
}

impl ErrorThenAnswerDriver {
    pub fn new(failures: usize, error: ModelError, answer: &str) -> Arc<Self> {
        Arc::new(Self {
            attempts: AtomicUsize::new(0),
            failures,
            error,
            answer: answer.to_owned(),
        })
    }
}

impl ModelDriver for ErrorThenAnswerDriver {
    fn driver_name(&self) -> &str {
        "flaky"
    }

    fn model_name(&self) -> &str {
        "probe-model"
    }

    fn stream(&self, _input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
        if attempt <= self.failures {
            return Err(self.error.clone());
        }
        let events = VecDeque::from([
            ModelEvent::TextDelta {
                delta: self.answer.clone(),
            },
            ModelEvent::Completed {
                finish_reason: FinishReason::Stop,
                usage: None,
            },
        ]);
        Ok(Box::new(TestStream { events }))
    }
}

pub enum ScriptedReply {
    Error(ModelError),
    Text(String),
    ToolCall {
        id: String,
        name: String,
        arguments: Value,
    },
}

pub struct ReplyDriver {
    replies: Mutex<VecDeque<ScriptedReply>>,
}

impl ReplyDriver {
    pub fn new(replies: Vec<ScriptedReply>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into_iter().collect()),
        })
    }
}

impl ModelDriver for ReplyDriver {
    fn driver_name(&self) -> &str {
        "reply-script"
    }

    fn model_name(&self) -> &str {
        "probe-model"
    }

    fn stream(&self, _input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let reply = self
            .replies
            .lock()
            .expect("replies lock")
            .pop_front()
            .ok_or_else(|| ModelError::driver("reply script exhausted"))?;
        let events = match reply {
            ScriptedReply::Error(error) => return Err(error),
            ScriptedReply::Text(text) => VecDeque::from([
                ModelEvent::TextDelta { delta: text },
                ModelEvent::Completed {
                    finish_reason: FinishReason::Stop,
                    usage: None,
                },
            ]),
            ScriptedReply::ToolCall {
                id,
                name,
                arguments,
            } => VecDeque::from([
                ModelEvent::ToolCallDelta(
                    agos_model::ToolCallDelta::new(0, arguments.to_string())
                        .with_call_id(id)
                        .with_name(name),
                ),
                ModelEvent::Completed {
                    finish_reason: FinishReason::ToolCalls,
                    usage: None,
                },
            ]),
        };
        Ok(Box::new(TestStream { events }))
    }
}

pub struct StreamErrorThenAnswerDriver {
    pub attempts: AtomicUsize,
    pub error: ModelError,
    pub answer: String,
}

impl StreamErrorThenAnswerDriver {
    pub fn new(error: ModelError, answer: &str) -> Arc<Self> {
        Arc::new(Self {
            attempts: AtomicUsize::new(0),
            error,
            answer: answer.to_owned(),
        })
    }
}

impl ModelDriver for StreamErrorThenAnswerDriver {
    fn driver_name(&self) -> &str {
        "stream-flaky"
    }

    fn model_name(&self) -> &str {
        "probe-model"
    }

    fn stream(&self, _input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
        let events = if attempt == 1 {
            VecDeque::from([
                ModelEvent::TextDelta {
                    delta: "partial before stream error".to_owned(),
                },
                ModelEvent::Error(self.error.clone()),
            ])
        } else {
            VecDeque::from([
                ModelEvent::TextDelta {
                    delta: self.answer.clone(),
                },
                ModelEvent::Completed {
                    finish_reason: FinishReason::Stop,
                    usage: None,
                },
            ])
        };
        Ok(Box::new(TestStream { events }))
    }
}
