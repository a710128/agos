//! Test-only fixtures and helpers for Agos workspaces.
//!
//! Spec: docs/architecture/testing.md

#![forbid(unsafe_code)]

// Declared architecture dependencies; replaced by real usage in later slices.
#[allow(unused_imports)]
use agos_protocol as _;
use serde_json as _;
