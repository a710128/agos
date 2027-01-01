//! File-backed memory subsystem (storage, journal, render, read-only tools).
//!
//! Spec: docs/architecture/memory-store.md, docs/architecture/memory-retrieval.md

#![forbid(unsafe_code)]
#![allow(dead_code)]

pub mod batch;
mod collect;
pub mod config;
mod fs;
pub mod journal;
pub mod model;
pub mod prompts;
mod queue;
mod recall;
pub mod render;
pub mod state;
pub mod store;
mod tidy;
pub mod tools;

#[cfg(test)]
mod tests;
