//! Test-only memory benchmark runner and harness.
//!
//! Spec: docs/architecture/testing.md

#![forbid(unsafe_code)]

// Declared architecture dependencies; replaced by real usage in later slices.
#[allow(unused_imports)]
use agos_bot as _;
use agos_domain as _;
use agos_kernel as _;
use agos_model as _;
use agos_model_rig as _;
use agos_storage as _;
use agos_thread as _;
use agos_tools as _;
