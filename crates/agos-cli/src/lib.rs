//! Agos client library and CLI binary.
//!
//! Spec: docs/architecture/protocol.md

#![forbid(unsafe_code)]

// Declared architecture dependencies; replaced by real usage in later slices.
#[allow(unused_imports)]
use agos_domain as _;
use agos_protocol as _;
