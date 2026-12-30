//! L0/L1/L2 layering and kernel public injection API tests.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/repository.md,
//! docs/decisions/ADR-0026-l0-l1-l2-layering-kernel-shell-and-composition-root.md

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use agos_domain::{
    ContentBlock, DeterministicIdGenerator, FinishReason, MessageSource, Provenance, Timestamp,
};
use agos_kernel::{
    Clock, ContextHook, HookHost, Kernel, KernelConfig, LifecycleHook, PreRetrievalHook,
    PreRetrievalSnapshot, SendMessageRequest, TimerMode, ToolHook,
};
use agos_model::{MockDriver, MockOutcome, MockScript, MockStep};
use agos_storage::Storage;
use agos_thread::{LifecycleEventContext, ToolSpec, ToolWaitability, WakeContext};

struct ManualClock;

impl Clock for ManualClock {
    fn now(&self) -> Timestamp {
        Timestamp::from_unix_millis(1_700_000_000_000)
    }
}

fn wait_until(timeout: Duration, what: &str, mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    loop {
        if check() {
            return;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn send_text(kernel: &Kernel, thread_id: &agos_domain::ThreadId, text: &str) {
    kernel
        .send_message(SendMessageRequest::new(
            thread_id.clone(),
            MessageSource::Client {
                client_id: "cli".to_owned(),
            },
            vec![ContentBlock::text(
                text,
                Provenance::Client {
                    client_id: "cli".to_owned(),
                },
            )],
        ))
        .expect("send");
}

fn base_config(driver: Arc<dyn agos_model::ModelDriver>) -> KernelConfig {
    KernelConfig::new(
        Storage::open_in_memory().expect("storage"),
        driver,
        Arc::new(ManualClock),
        Box::new(DeterministicIdGenerator::new(1_700_000_000_000)),
    )
    .with_timer_mode(TimerMode::Manual)
}

#[test]
fn inv_repo_10_kernel_default_no_tools_build_uses_injected_model_driver() {
    // INV-REPO-10, INV-KERNEL-1, INV-KERNEL-4: the default L1 kernel build has
    // no tools dependency or extension runtime and invokes only the injected
    // neutral ModelDriver; a simple turn still completes without L2 hooks.
    let driver = Arc::new(MockDriver::new(MockScript::new(vec![MockStep::new(
        MockOutcome::response(["ok"], FinishReason::Stop),
    )])));
    let kernel = Kernel::new(base_config(driver.clone()));
    let bot = kernel
        .create_bot(Some("assistant".to_owned()))
        .expect("bot");
    let thread = kernel
        .create_thread(bot.id(), Some("main".to_owned()))
        .expect("thread");
    send_text(&kernel, thread.id(), "hello");
    wait_until(Duration::from_secs(3), "default kernel turn", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|message| message.content()[0].text_content() == Some("ok"))
    });
    assert_eq!(driver.consumed_steps(), 1);
}

struct ContextRecorder {
    name: &'static str,
    log: Arc<Mutex<Vec<String>>>,
}

impl ContextHook for ContextRecorder {
    fn on_wake_sync(
        &self,
        _ctx: &WakeContext,
        _host: &dyn HookHost,
    ) -> Vec<agos_thread::ContextContribution> {
        self.log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(format!("context:wake:{}", self.name));
        Vec::new()
    }

    fn pre_retrieval(&self, _ctx: &WakeContext, _host: &dyn HookHost) {
        self.log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(format!("context:pre:{}", self.name));
    }
}

struct ToolRecorder {
    name: &'static str,
    log: Arc<Mutex<Vec<String>>>,
}

impl ToolHook for ToolRecorder {
    fn tool_specs(&self, _thread_id: &agos_domain::ThreadId) -> Vec<ToolSpec> {
        self.log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(format!("tool:{}", self.name));
        vec![ToolSpec::new(
            "dup",
            serde_json::json!({"type": "object"}),
            ToolWaitability::NonWaitable,
        )]
    }
}

struct LifecycleRecorder {
    name: &'static str,
    log: Arc<Mutex<Vec<String>>>,
}

impl LifecycleHook for LifecycleRecorder {
    fn on_interrupt(&self, _ctx: &LifecycleEventContext, _host: &dyn HookHost) {
        self.log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(format!("lifecycle:{}", self.name));
    }

    fn has_active_extension_work(
        &self,
        _thread_id: &agos_domain::ThreadId,
        _host: &dyn HookHost,
    ) -> bool {
        true
    }
}

struct PortRecorder {
    log: Arc<Mutex<Vec<String>>>,
}

impl PreRetrievalHook for PortRecorder {
    fn pre_retrieve(&self, _snapshot: PreRetrievalSnapshot<'_>) {
        self.log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push("port:pre".to_owned());
    }
}

fn position(log: &[String], needle: &str) -> usize {
    log.iter()
        .position(|entry| entry == needle)
        .unwrap_or_else(|| panic!("missing log entry {needle}: {log:?}"))
}

#[test]
fn inv_kernel_1_kernel_injected_hooks_keep_fixed_registration_order() {
    // INV-KERNEL-1, INV-REPO-10: kernel keeps a fixed registration order:
    // internal context hook first, then injected context/tool/lifecycle hooks
    // in registration order; the ModelDriver is injected via KernelConfig.
    let log = Arc::new(Mutex::new(Vec::new()));
    let driver = Arc::new(MockDriver::new(MockScript::new(vec![MockStep::new(
        MockOutcome::response(["done"], FinishReason::Stop),
    )])));
    let config = base_config(driver)
        .with_pre_retrieval(Arc::new(PortRecorder {
            log: Arc::clone(&log),
        }))
        .with_context_hook(Arc::new(ContextRecorder {
            name: "c1",
            log: Arc::clone(&log),
        }))
        .with_context_hook(Arc::new(ContextRecorder {
            name: "c2",
            log: Arc::clone(&log),
        }))
        .with_tool_hook(Arc::new(ToolRecorder {
            name: "t1",
            log: Arc::clone(&log),
        }))
        .with_tool_hook(Arc::new(ToolRecorder {
            name: "t2",
            log: Arc::clone(&log),
        }))
        .with_lifecycle_hook(Arc::new(LifecycleRecorder {
            name: "l1",
            log: Arc::clone(&log),
        }))
        .with_lifecycle_hook(Arc::new(LifecycleRecorder {
            name: "l2",
            log: Arc::clone(&log),
        }));
    let kernel = Kernel::new(config);
    let bot = kernel
        .create_bot(Some("assistant".to_owned()))
        .expect("bot");
    let thread = kernel
        .create_thread(bot.id(), Some("main".to_owned()))
        .expect("thread");
    send_text(&kernel, thread.id(), "hello");
    wait_until(Duration::from_secs(3), "hook-ordered turn", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|message| message.content()[0].text_content() == Some("done"))
    });
    let interrupted = kernel
        .interrupt_thread(thread.id(), false)
        .expect("interrupt");
    assert!(interrupted);
    let entries = log.lock().unwrap_or_else(PoisonError::into_inner).clone();
    assert!(
        position(&entries, "port:pre") < position(&entries, "context:pre:c1"),
        "kernel internal context hook must run before injected hooks: {entries:?}"
    );
    assert!(position(&entries, "context:pre:c1") < position(&entries, "context:pre:c2"));
    assert!(
        position(&entries, "context:wake:c1") < position(&entries, "context:wake:c2"),
        "injected context hooks must run in registration order: {entries:?}"
    );
    assert!(
        position(&entries, "tool:t1") < position(&entries, "tool:t2"),
        "injected tool hooks must run in registration order: {entries:?}"
    );
    assert!(
        position(&entries, "lifecycle:l1") < position(&entries, "lifecycle:l2"),
        "injected lifecycle hooks must run in registration order: {entries:?}"
    );
}
