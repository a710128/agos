//! Process-level runtime host primitives: pool, timer thread and scheduler host.
//!
//! Spec: docs/architecture/scheduler.md

#![forbid(unsafe_code)]

// Declared architecture dependencies; replaced by real usage in later slices.
#[allow(unused_imports)]
use agos_domain as _;
use agos_scheduler as _;
