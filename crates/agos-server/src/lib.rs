//! Product composition root and Agos server binary.
//!
//! Spec: docs/architecture/protocol.md

#![forbid(unsafe_code)]

// Declared architecture dependencies; replaced by real usage in later slices.
#[allow(unused_imports)]
use agos_bot as _;
use agos_domain as _;
use agos_kernel as _;
use agos_model as _;
use agos_model_rig as _;
use agos_protocol as _;
use agos_storage as _;
use agos_tools as _;
