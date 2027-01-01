//! JSON-RPC 2.0 + NDJSON wire protocol, UDS server and CLI client.
//!
//! Spec: docs/architecture/protocol.md

#![forbid(unsafe_code)]

// Declared architecture dependencies; replaced by real usage in later slices.
#[allow(unused_imports)]
use agos_domain as _;
use serde as _;
use serde_json as _;
