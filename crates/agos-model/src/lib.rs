//! ModelDriver boundary, normalized request/stream events, and deterministic Mock driver.
//!
//! Spec: docs/architecture/models.md

#![forbid(unsafe_code)]

pub mod cancel;
pub mod event;
pub mod input;
pub mod mock;
pub mod projection;

pub use agos_domain::{
    ContentBlock, FinishReason, Message, MessageId, MessageItemType, MessageSource, Provenance,
    ThreadId, Timestamp, ToolCallId,
};
pub use cancel::CancellationToken;
pub use event::{ModelDriver, ModelError, ModelErrorKind, ModelEvent, ModelStream, ToolCallDelta};
pub use input::{ModelInput, ModelOptions, ToolDefinition};
pub use mock::{
    MOCK_DRIVER_NAME, MockDriver, MockOutcome, MockScript, MockStep, RequestExpectation,
};
pub use projection::{
    ERROR_CONTEXT_CLOSE_TAG, ERROR_CONTEXT_OPEN_TAG, MEMORY_CHANGE_CLOSE_TAG,
    MEMORY_CHANGE_OPEN_TAG, MEMORY_CONTEXT_CLOSE_TAG, MEMORY_CONTEXT_OPEN_TAG, ModelAnnotation,
    ProjectedRole, SyntheticMarker, TOOL_UNAVAILABLE_CLOSE_TAG, TOOL_UNAVAILABLE_MESSAGE,
    TOOL_UNAVAILABLE_OPEN_TAG, project_messages, projected_role, render_error_context,
    render_memory_change, render_memory_context, render_synthetic_marker,
    render_tool_unavailable_notice,
};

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
