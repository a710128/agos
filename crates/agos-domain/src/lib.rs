//! Pure domain types, events and shared immutable history views for Agos.
//!
//! Spec: docs/architecture/persistence.md

#![forbid(unsafe_code)]

// Declared architecture dependencies; replaced by real usage in later slices.
#[allow(unused_imports)]
use serde as _;
