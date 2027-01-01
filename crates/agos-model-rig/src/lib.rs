//! L2 `rig-core` ModelDriver adapter: request projection, stream normalization,
//! neutral error mapping, cooperative cancellation, and shared runtime.
//!
//! Spec: docs/architecture/models.md

#![forbid(unsafe_code)]

pub mod cache;
mod config;
mod error;
mod mapping;
mod runtime;
mod stream;

pub use cache::{
    CacheDiffLayer, CachePrefixMatch, ProviderCachePrefix, match_cache_prefix,
    provider_cache_prefix, provider_cache_prefix_from_request,
};
pub use config::{
    ModelRigConfig, RIG_DRIVER_NAME, RigBuildError, RigModelDriver, RigProvider, build_rig_driver,
};
