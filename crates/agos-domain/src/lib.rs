//! Pure domain types for Agos.
//!
//! Spec: docs/architecture/threads.md
//!
//! This crate contains only pure domain types and validation. It performs no I/O,
//! reads no system clock, and depends on no runtime, storage, protocol, or model SDK types.

#![forbid(unsafe_code)]

pub mod entity;
pub mod events;
pub mod finish;
pub mod id;
pub mod inbox;
pub mod json;
pub mod message;
pub mod timestamp;
pub mod tool;

pub use entity::{Bot, BotStatus, DEFAULT_PRIORITY, Thread, ThreadStatus};
pub use events::{
    CopiedFrom, Durability, EventEnvelope, EventKind, EventPayload, SubscribeOptions,
    SubscriptionHandle, ThreadEventBatch, ThreadEventDelivery, ThreadSubscriber,
};
pub use finish::{FinishReason, FinishReasonParseError};
pub use id::{
    BOT_ID_PREFIX, BotId, CALL_ID_PREFIX, DeterministicIdGenerator, IdError, IdGenerator,
    MESSAGE_ID_PREFIX, MessageId, SUBSCRIPTION_ID_PREFIX, SUBTHREAD_ID_PREFIX, SubscriptionId,
    SubthreadId, THREAD_ID_PREFIX, TURN_ID_PREFIX, ThreadId, ToolCallId, TurnId,
};
pub use inbox::{DeliveryMode, InboxItem, InboxItemType};
pub use json::JsonValue;
pub use message::{ContentBlock, Message, MessageItemType, MessageSource, Provenance};
pub use timestamp::Timestamp;
pub use tool::{ErrorInfo, JobStatus, JobType, NotificationState, ToolCallStatus};

#[cfg(test)]
mod tests {
    /// INV-REPO-2: agos-domain must not depend on I/O, tokio, storage, protocol,
    /// or vendor SDK crates. The manifest is checked at compile time so this test
    /// stays pure and deterministic.
    #[test]
    fn inv_repo_2_domain_has_no_forbidden_dependencies() {
        let manifest = include_str!("../Cargo.toml");
        let dependencies = manifest
            .split("[dependencies]")
            .nth(1)
            .unwrap_or("")
            .split('[')
            .next()
            .unwrap_or("");
        for forbidden in [
            "tokio",
            "agos-storage",
            "agos-protocol",
            "agos-model",
            "agos-kernel",
            "agos-server",
            "reqwest",
            "hyper",
        ] {
            assert!(
                !dependencies.contains(forbidden),
                "forbidden dependency {forbidden} found in agos-domain"
            );
        }
    }
}
