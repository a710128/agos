//! Real model driver adapter over rig-core and tokio.
//!
//! Spec: docs/architecture/models.md

#![forbid(unsafe_code)]

// Declared architecture dependencies; replaced by real usage in later slices.
#[allow(unused_imports)]
use agos_model as _;
