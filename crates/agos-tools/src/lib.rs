//! Tool runtime, minimal registry shell, and test-support fakes.
//!
//! Spec: docs/architecture/tools.md

#![forbid(unsafe_code)]

pub mod runtime;

#[cfg(any(feature = "test-support", test))]
pub mod fakes;

pub use runtime::{ToolHandler, ToolRuntime};
