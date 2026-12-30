//! Agos L1 kernel runtime shell and M2 runtime orchestration.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/threads.md,
//! docs/architecture/persistence.md, docs/architecture/models.md,
//! docs/architecture/scheduler.md, docs/architecture/tools.md,
//! docs/architecture/protocol.md

#![forbid(unsafe_code)]

pub mod clock;
pub mod error;
mod executor;
pub mod kernel;
pub mod port;
mod scheduler_host;
mod timer;

pub use agos_scheduler::{
    ModelPoolConfig, RetryPolicy, SchedulerConfig, SchedulerMetrics, ThreadPhase,
    ThreadSnapshot as SchedulerThreadSnapshot,
};
pub use agos_thread::{
    ContextHook, ExtensionRuntime, ExtensionWorkCounts, HookHost, HookLedgerRow, HookLedgerSource,
    LifecycleHook, NoopExtensionRuntime, NoopHookLedgerSource, ToolHook,
};
pub use clock::{Clock, SystemClock};
pub use error::KernelError;
pub use kernel::{
    DeferredSendOutcome, ForkThreadOutcome, Kernel, KernelConfig, LifecycleOutcome, RecoveryEvent,
    RestartRecoveryReport, ResumeExhaustedReport, ResumeReport, SendMessageOutcome,
    SendMessageRequest, ThreadSnapshot,
};
pub use port::{NoopPreRetrieval, PreRetrievalHook, PreRetrievalSnapshot};
pub use timer::TimerMode;

#[cfg(test)]
mod manifest_tests {
    /// INV-KERNEL-1, INV-KERNEL-4, INV-MODEL-1, INV-REPO-7, INV-REPO-10: the
    /// kernel stays an infrastructure-only L1 runtime shell and invokes models
    /// only through the neutral ModelDriver boundary; it depends only on L0
    /// crates + agos-bot and does not depend on provider SDKs, HTTP/transport,
    /// UDS, CLI, server crates, agos-tools, or agos-model-rig. Integration tests
    /// inject agos-tools/test-support via dev-dependencies.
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
            "agos-bot",
            "agos-domain",
            "agos-model",
            "agos-scheduler",
            "agos-storage",
            "agos-thread",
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
        assert!(
            !dependencies.contains("agos-tools"),
            "agos-kernel normal dependencies must not include L2 agos-tools; tests inject hooks via dev-dependencies"
        );
        assert!(
            dependencies.contains("agos-bot"),
            "agos-kernel must wire the agos-bot lifecycle/ownership package"
        );
        let dev_dependencies = manifest.split("[dev-dependencies]").nth(1).unwrap_or("");
        assert!(
            dev_dependencies.contains("agos-tools") && dev_dependencies.contains("test-support"),
            "agos-kernel dev-dependencies must enable agos-tools/test-support for test fixtures"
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
