//! Tool runtime, jobs, wait and subagent support.
//!
//! Spec: docs/architecture/tools.md

#![forbid(unsafe_code)]

// Declared architecture dependencies; replaced by real usage in later slices.
#[allow(unused_imports)]
use agos_domain as _;
use agos_model as _;
use agos_thread as _;
use serde_json as _;
