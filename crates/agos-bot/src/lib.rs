//! Bot aggregate, ownership tree and file-backed memory subsystem.
//!
//! Spec: docs/architecture/kernel.md

#![forbid(unsafe_code)]

mod memory;

// Declared architecture dependencies; replaced by real usage in later slices.
#[allow(unused_imports)]
use agos_domain as _;
use agos_model as _;
use agos_thread as _;
use serde_json as _;
