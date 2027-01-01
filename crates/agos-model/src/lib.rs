//! Neutral model driver boundary, projection helpers, and deterministic mock.
//!
//! Spec: docs/architecture/models.md

#![forbid(unsafe_code)]

pub mod cancel;
pub mod event;
pub mod input;
pub mod mock;
pub mod projection;

pub use agos_domain::{
    ContentBlock, FinishReason, ItemType, Message, MessageId, MessageSource, Provenance, ThreadId,
    Timestamp, ToolCallId,
};
pub use cancel::CancellationToken;
pub use event::{ModelDriver, ModelError, ModelErrorKind, ModelEvent, ModelStream, ToolCallDelta};
pub use input::{ModelInput, ModelOptions, ToolDefinition};
pub use mock::{
    MOCK_DRIVER_NAME, MockDriver, MockOutcome, MockScript, MockStep, RequestExpectation,
};
pub use projection::{
    DEFAULT_TASK_RECENT, ERROR_CONTEXT_MARKER, MEMORY_CONTEXT_MARKER, ProjectedRole, StableMarker,
    SystemSection, TOOL_UNAVAILABLE_MARKER, TailBlock, TailBlockKind, assemble_full_input,
    assemble_task_scoped_input, bounded_recent, fingerprint, normalized_json, projected_role,
    render_marked_block, tool_schema_from_domain,
};
