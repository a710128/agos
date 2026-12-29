//! Agos kernel composition root and M2 runtime orchestration.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/threads.md,
//! docs/architecture/persistence.md, docs/architecture/models.md,
//! docs/architecture/scheduler.md, docs/architecture/tools.md,
//! docs/architecture/protocol.md

#![forbid(unsafe_code)]

pub mod clock;
pub mod error;
pub mod event;
mod executor;
mod fake;
pub mod kernel;
pub mod port;
mod scheduler_host;
mod timer;
mod tools;

pub use agos_scheduler::{
    ModelPoolConfig, RetryPolicy, SchedulerConfig, SchedulerMetrics, ThreadPhase,
    ThreadSnapshot as SchedulerThreadSnapshot,
};
pub use clock::{Clock, SystemClock};
pub use error::KernelError;
pub use event::{ThreadTurnEvent, TurnBlockType, TurnEvent, TurnEventListener, TurnFailure};
pub use fake::FakeToolController;
pub use kernel::{
    DeferredSendOutcome, Kernel, KernelConfig, LifecycleOutcome, SendMessageOutcome,
    SendMessageRequest, ThreadSnapshot, WakeOutcome,
};
pub use port::{
    NoopPreRetrieval, PreRetrievalHook, PreRetrievalSnapshot, ToolIdempotencyGuard, ToolInvocation,
    ToolInvocationResult, ToolInvocationStatus, ToolInvoker,
};
pub use timer::TimerMode;

#[cfg(test)]
mod manifest_tests {
    /// INV-KERNEL-1, INV-KERNEL-4, INV-MODEL-1, INV-REPO-7: the kernel stays
    /// infrastructure-only and invokes models only
    /// through the neutral ModelDriver boundary and does not depend on provider
    /// SDKs, HTTP/transport, UDS, CLI, or server crates. It may depend on the
    /// pure-policy agos-scheduler crate.
    #[test]
    fn inv_kernel_4_and_inv_repo_7_kernel_dependencies_stay_kernel_safe() {
        let manifest = include_str!("../Cargo.toml");
        let dependencies = manifest
            .split("[dependencies]")
            .nth(1)
            .unwrap_or("")
            .split('[')
            .next()
            .unwrap_or("");
        let allowed = [
            "agos-domain",
            "agos-model",
            "agos-scheduler",
            "agos-storage",
            "agos-thread",
            "serde_json",
        ];
        for line in dependencies.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let name = line.split(['=', ' ']).next().unwrap_or(line);
            assert!(
                allowed.contains(&name),
                "unexpected agos-kernel dependency: {name}"
            );
        }
        assert!(
            dependencies.contains("agos-scheduler"),
            "agos-kernel must depend on the pure-policy agos-scheduler crate"
        );
        let scheduler_manifest = include_str!("../../agos-scheduler/Cargo.toml");
        let scheduler_dependencies = scheduler_manifest
            .split("[dependencies]")
            .nth(1)
            .unwrap_or("")
            .split('[')
            .next()
            .unwrap_or("");
        assert!(scheduler_dependencies.contains("agos-domain"));
        for forbidden in [
            "agos-storage",
            "agos-kernel",
            "tokio",
            "serde",
            "serde_json",
        ] {
            assert!(
                !scheduler_dependencies.contains(forbidden),
                "agos-scheduler must stay pure policy; unexpected {forbidden}"
            );
        }
        for forbidden in [
            "agos-cli",
            "agos-client",
            "agos-protocol",
            "agos-server",
            "tokio",
            "interprocess",
            "reqwest",
            "hyper",
            "ureq",
            "http",
            "openai",
            "anthropic",
            "google",
            "gemini",
            "rig",
            "genai",
        ] {
            assert!(
                !dependencies.contains(forbidden),
                "forbidden dependency {forbidden} found in agos-kernel"
            );
        }
    }
}
