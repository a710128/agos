//! Agos kernel composition root and M1 single-turn orchestration.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/threads.md,
//! docs/architecture/persistence.md, docs/architecture/models.md,
//! docs/architecture/protocol.md

#![forbid(unsafe_code)]

pub mod clock;
pub mod error;
pub mod event;
pub mod kernel;
pub mod port;

pub use clock::{Clock, SystemClock};
pub use error::KernelError;
pub use event::{ThreadTurnEvent, TurnBlockType, TurnEvent, TurnEventListener, TurnFailure};
pub use kernel::{
    Kernel, KernelConfig, SendMessageOutcome, SendMessageRequest, ThreadSnapshot, WakeOutcome,
};
pub use port::{NoopPreRetrieval, PreRetrievalHook, PreRetrievalSnapshot};

#[cfg(test)]
mod manifest_tests {
    /// INV-KERNEL-4, INV-MODEL-1, INV-REPO-7: the kernel invokes models only
    /// through the neutral ModelDriver boundary and does not depend on provider
    /// SDKs, HTTP/transport, UDS, CLI, or server crates.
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
        let allowed = ["agos-domain", "agos-model", "agos-storage", "serde_json"];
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
