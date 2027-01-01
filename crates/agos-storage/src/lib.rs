//! SQLite event log, history graph and projections adapter.
//!
//! Spec: docs/architecture/persistence.md

#![forbid(unsafe_code)]

// Declared architecture dependencies; replaced by real usage in later slices.
#[allow(unused_imports)]
use agos_domain as _;
