//! Neutral model driver boundary, projection helpers and deterministic mock.
//!
//! Spec: docs/architecture/models.md

#![forbid(unsafe_code)]

// Declared architecture dependencies; replaced by real usage in later slices.
#[allow(unused_imports)]
use agos_domain as _;
use serde as _;
use serde_json as _;
