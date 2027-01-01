//! Thin L1 kernel orchestration and port implementations.
//!
//! Spec: docs/architecture/kernel.md

#![forbid(unsafe_code)]

// Declared architecture dependencies; replaced by real usage in later slices.
#[allow(unused_imports)]
use agos_bot as _;
use agos_domain as _;
use agos_model as _;
use agos_runtime_host as _;
use agos_scheduler as _;
use agos_storage as _;
use agos_thread as _;
