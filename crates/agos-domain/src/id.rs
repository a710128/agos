//! Prefixed opaque identifiers and injected deterministic ID generation.
//!
//! Spec: docs/architecture/persistence.md

use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::str::FromStr;
use std::sync::Mutex;

/// Prefix for Bot identifiers.
pub const BOT_ID_PREFIX: &str = "bot_";
/// Prefix for Thread identifiers.
pub const THREAD_ID_PREFIX: &str = "thr_";
/// Prefix for Message identifiers.
pub const MESSAGE_ID_PREFIX: &str = "msg_";
/// Prefix for Turn identifiers.
pub const TURN_ID_PREFIX: &str = "turn_";
/// Prefix for subagent identifiers.
pub const SUBAGENT_ID_PREFIX: &str = "sub_";
/// Prefix for tool-call identifiers.
pub const TOOL_CALL_ID_PREFIX: &str = "call_";
/// Prefix for subscription identifiers.
pub const SUBSCRIPTION_ID_PREFIX: &str = "subscription_";
/// Prefix for history-segment identifiers.
pub const SEGMENT_ID_PREFIX: &str = "seg_";
/// Prefix for pre-response gate identifiers.
pub const GATE_ID_PREFIX: &str = "gat_";

/// Error returned when a prefixed identifier string is invalid.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdError {
    /// The value does not start with the identifier kind's expected prefix.
    WrongPrefix {
        /// Prefix required for the identifier kind.
        expected: &'static str,
    },
    /// The UUID portion is not a canonical lowercase UUIDv7.
    InvalidUuidV7,
}

impl fmt::Display for IdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongPrefix { expected } => {
                write!(f, "identifier must start with prefix {expected}")
            }
            Self::InvalidUuidV7 => f.write_str("identifier must contain a canonical UUIDv7"),
        }
    }
}

impl std::error::Error for IdError {}

fn is_canonical_uuid_v7(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (index, byte) in bytes.iter().enumerate() {
        match index {
            8 | 13 | 18 | 23 => {
                if *byte != b'-' {
                    return false;
                }
            }
            _ => {
                if !matches!(*byte, b'0'..=b'9' | b'a'..=b'f') {
                    return false;
                }
            }
        }
    }
    bytes[14] == b'7' && matches!(bytes[19], b'8' | b'9' | b'a' | b'b')
}

fn validate_prefixed_uuid_v7(prefix: &'static str, value: &str) -> Result<(), IdError> {
    let uuid = match value.strip_prefix(prefix) {
        Some(uuid) => uuid,
        None => return Err(IdError::WrongPrefix { expected: prefix }),
    };
    if is_canonical_uuid_v7(uuid) {
        Ok(())
    } else {
        Err(IdError::InvalidUuidV7)
    }
}

macro_rules! define_id {
    ($(#[$meta:meta])* $name:ident, $prefix:expr) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(String);

        impl $name {
            /// The prefix required for this identifier kind.
            pub const PREFIX: &'static str = $prefix;

            /// Parse and validate an opaque prefixed UUIDv7 string.
            pub fn parse(value: impl AsRef<str>) -> Result<Self, IdError> {
                let value = value.as_ref();
                validate_prefixed_uuid_v7($prefix, value)?;
                Ok(Self(value.to_owned()))
            }

            /// Borrow the opaque string value.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl FromStr for $name {
            type Err = IdError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Self::parse(s)
            }
        }

        impl TryFrom<&str> for $name {
            type Error = IdError;

            fn try_from(value: &str) -> Result<Self, Self::Error> {
                Self::parse(value)
            }
        }

        impl TryFrom<String> for $name {
            type Error = IdError;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                validate_prefixed_uuid_v7($prefix, &value)?;
                Ok(Self(value))
            }
        }

        impl From<$name> for String {
            fn from(value: $name) -> Self {
                value.0
            }
        }

        impl Serialize for $name {
            fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
            where
                S: Serializer,
            {
                serializer.serialize_str(&self.0)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                let value = String::deserialize(deserializer)?;
                Self::parse(&value).map_err(D::Error::custom)
            }
        }
    };
}

define_id!(
    /// Opaque identifier for a Bot (`bot_` + UUIDv7).
    BotId,
    BOT_ID_PREFIX
);

define_id!(
    /// Opaque identifier for a Thread (`thr_` + UUIDv7).
    ThreadId,
    THREAD_ID_PREFIX
);

define_id!(
    /// Opaque identifier for a Message (`msg_` + UUIDv7).
    MessageId,
    MESSAGE_ID_PREFIX
);

define_id!(
    /// Opaque identifier for a model request Turn (`turn_` + UUIDv7).
    TurnId,
    TURN_ID_PREFIX
);

define_id!(
    /// Opaque identifier for a subagent (`sub_` + UUIDv7).
    SubagentId,
    SUBAGENT_ID_PREFIX
);

define_id!(
    /// Opaque identifier for a tool call (`call_` + UUIDv7).
    ToolCallId,
    TOOL_CALL_ID_PREFIX
);

define_id!(
    /// Opaque identifier for a subscription (`subscription_` + UUIDv7).
    SubscriptionId,
    SUBSCRIPTION_ID_PREFIX
);

define_id!(
    /// Opaque identifier for an immutable history segment (`seg_` + UUIDv7).
    SegmentId,
    SEGMENT_ID_PREFIX
);

define_id!(
    /// Opaque identifier for a pre-response gate (`gat_` + UUIDv7).
    GateId,
    GATE_ID_PREFIX
);

/// Port for generating domain identifiers without reading the wall clock in domain code.
///
/// Implementations are injectable and shareable; tests use
/// [`DeterministicIdGenerator`] for repeatable identifiers. Methods take `&self`
/// so hosts can expose `&dyn IdGenerator`.
pub trait IdGenerator: Send + Sync {
    /// Generate a new Bot identifier.
    fn next_bot_id(&self) -> BotId;
    /// Generate a new Thread identifier.
    fn next_thread_id(&self) -> ThreadId;
    /// Generate a new Message identifier.
    fn next_message_id(&self) -> MessageId;
    /// Generate a new Turn identifier.
    fn next_turn_id(&self) -> TurnId;
    /// Generate a new subagent identifier.
    fn next_subagent_id(&self) -> SubagentId;
    /// Generate a new tool-call identifier.
    fn next_tool_call_id(&self) -> ToolCallId;
    /// Generate a new subscription identifier.
    fn next_subscription_id(&self) -> SubscriptionId;
    /// Generate a new history-segment identifier.
    fn next_segment_id(&self) -> SegmentId;
    /// Generate a new gate identifier.
    fn next_gate_id(&self) -> GateId;
}

#[derive(Debug)]
struct GeneratorState {
    unix_millis: u64,
    counter: u128,
}

/// Pure deterministic [`IdGenerator`] driven by an injected timestamp and a counter.
///
/// This type never reads the system clock or entropy. Identical construction and
/// call sequences produce identical identifiers.
#[derive(Debug)]
pub struct DeterministicIdGenerator {
    state: Mutex<GeneratorState>,
}

impl DeterministicIdGenerator {
    /// Create a generator whose UUIDv7 timestamp component is fixed at `unix_millis`.
    pub fn new(unix_millis: u64) -> Self {
        Self {
            state: Mutex::new(GeneratorState {
                unix_millis,
                counter: 0,
            }),
        }
    }

    /// Change the injected timestamp used for subsequently generated identifiers.
    pub fn set_unix_millis(&self, unix_millis: u64) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.unix_millis = unix_millis;
    }

    fn next_prefixed(&self, prefix: &str) -> String {
        let (unix_millis, counter) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let counter = state.counter;
            state.counter = state.counter.wrapping_add(1);
            (state.unix_millis, counter)
        };
        let rand_a = ((counter >> 62) & 0x0fff) as u16;
        let rand_b = (counter & ((1_u128 << 62) - 1)) as u64;
        let uuid = format_uuid_v7(unix_millis, rand_a, rand_b);
        format!("{prefix}{uuid}")
    }
}

impl Clone for DeterministicIdGenerator {
    fn clone(&self) -> Self {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self {
            state: Mutex::new(GeneratorState {
                unix_millis: state.unix_millis,
                counter: state.counter,
            }),
        }
    }
}

fn format_uuid_v7(unix_millis: u64, rand_a: u16, rand_b: u64) -> String {
    let millis = unix_millis & 0x0000_ffff_ffff_ffff;
    let mut bytes = [0_u8; 16];
    for (index, byte) in bytes[..6].iter_mut().enumerate() {
        *byte = (millis >> (40 - 8 * index)) as u8;
    }
    bytes[6] = 0x70 | ((rand_a >> 8) as u8 & 0x0f);
    bytes[7] = rand_a as u8;
    bytes[8] = 0x80 | ((rand_b >> 56) as u8 & 0x3f);
    for index in 0..7 {
        bytes[9 + index] = (rand_b >> (48 - 8 * index)) as u8;
    }

    let mut out = String::with_capacity(36);
    for (index, byte) in bytes.iter().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            out.push('-');
        }
        fmt::Write::write_fmt(&mut out, format_args!("{byte:02x}"))
            .expect("writing to String cannot fail");
    }
    out
}

impl IdGenerator for DeterministicIdGenerator {
    fn next_bot_id(&self) -> BotId {
        BotId::parse(self.next_prefixed(BOT_ID_PREFIX)).expect("generated BotId is valid")
    }

    fn next_thread_id(&self) -> ThreadId {
        ThreadId::parse(self.next_prefixed(THREAD_ID_PREFIX)).expect("generated ThreadId is valid")
    }

    fn next_message_id(&self) -> MessageId {
        MessageId::parse(self.next_prefixed(MESSAGE_ID_PREFIX))
            .expect("generated MessageId is valid")
    }

    fn next_turn_id(&self) -> TurnId {
        TurnId::parse(self.next_prefixed(TURN_ID_PREFIX)).expect("generated TurnId is valid")
    }

    fn next_subagent_id(&self) -> SubagentId {
        SubagentId::parse(self.next_prefixed(SUBAGENT_ID_PREFIX))
            .expect("generated SubagentId is valid")
    }

    fn next_tool_call_id(&self) -> ToolCallId {
        ToolCallId::parse(self.next_prefixed(TOOL_CALL_ID_PREFIX))
            .expect("generated ToolCallId is valid")
    }

    fn next_subscription_id(&self) -> SubscriptionId {
        SubscriptionId::parse(self.next_prefixed(SUBSCRIPTION_ID_PREFIX))
            .expect("generated SubscriptionId is valid")
    }

    fn next_segment_id(&self) -> SegmentId {
        SegmentId::parse(self.next_prefixed(SEGMENT_ID_PREFIX))
            .expect("generated SegmentId is valid")
    }

    fn next_gate_id(&self) -> GateId {
        GateId::parse(self.next_prefixed(GATE_ID_PREFIX)).expect("generated GateId is valid")
    }
}
