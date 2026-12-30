//! L2 `rig-core` ModelDriver adapter: neutral input/projection conversion,
//! stream normalization, neutral error mapping, and cooperative cancellation.
//!
//! Spec: docs/architecture/models.md

#![forbid(unsafe_code)]

mod config;
mod error;
mod mapping;
mod stream;

pub use config::{RIG_DRIVER_NAME, RigConfigError, RigModelConfig, RigModelDriver, RigProvider};
