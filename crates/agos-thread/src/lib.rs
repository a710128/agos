//! Thread state machine, lane, history chain and lightweight fork.
//!
//! Spec: docs/architecture/threads.md

#![forbid(unsafe_code)]

// Declared architecture dependencies; replaced by real usage in later slices.
#[allow(unused_imports)]
use agos_domain as _;
use agos_model as _;
