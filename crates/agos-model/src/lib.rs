//! ModelDriver boundary, normalized request/stream events, and deterministic Mock driver.
//!
//! Spec: docs/architecture/models.md

#![forbid(unsafe_code)]

pub mod event;
pub mod mock;
pub mod request;

pub use agos_domain::FinishReason;
pub use event::{ModelDriver, ModelError, ModelErrorKind, ModelEvent, ModelStream, ToolCallDelta};
pub use mock::{
    MOCK_DRIVER_NAME, MockDriver, MockOutcome, MockScript, MockStep, RequestExpectation,
};
pub use request::{CancellationToken, ModelOptions, ModelRequest, ToolDefinition};

#[cfg(test)]
mod manifest_tests {
    /// INV-MODEL-1: the ModelDriver boundary and agos-model crate stay
    /// provider-neutral; no provider SDK, wire protocol, or HTTP dependencies.
    #[test]
    fn inv_model_1_model_crate_has_no_provider_sdk_or_http_dependencies() {
        let manifest = include_str!("../Cargo.toml");
        let dependencies = manifest
            .split("[dependencies]")
            .nth(1)
            .unwrap_or("")
            .split('[')
            .next()
            .unwrap_or("");
        let allowed = ["agos-domain", "serde", "serde_json"];
        for line in dependencies.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let name = line.split(['=', ' ']).next().unwrap_or(line);
            assert!(
                allowed.contains(&name),
                "unexpected agos-model dependency: {name}"
            );
        }
        for forbidden in [
            "reqwest",
            "hyper",
            "ureq",
            "http",
            "openai",
            "anthropic",
            "google",
            "gemini",
            "rig",
            "rig-core",
            "genai",
            "tokio",
            "agos-protocol",
            "agos-kernel",
        ] {
            assert!(
                !dependencies.contains(forbidden),
                "forbidden dependency {forbidden} found in agos-model"
            );
        }
    }
}
