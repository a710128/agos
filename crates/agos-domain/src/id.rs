//! Prefixed opaque identifiers and injected, deterministic ID generation.
//!
//! Spec: docs/architecture/threads.md

use std::fmt;
use std::str::FromStr;

/// Prefix for Bot identifiers.
pub const BOT_ID_PREFIX: &str = "bot_";
/// Prefix for Thread identifiers.
pub const THREAD_ID_PREFIX: &str = "thr_";
/// Prefix for Message identifiers.
pub const MESSAGE_ID_PREFIX: &str = "msg_";
/// Prefix for Turn identifiers.
pub const TURN_ID_PREFIX: &str = "turn_";
/// Prefix for Subthread identifiers.
pub const SUBTHREAD_ID_PREFIX: &str = "sub_";
/// Prefix for Subscription identifiers.
pub const SUBSCRIPTION_ID_PREFIX: &str = "subscription_";
/// Prefix for ToolCall identifiers.
pub const CALL_ID_PREFIX: &str = "call_";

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

        impl serde::Serialize for $name {
            fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
            where
                S: serde::Serializer,
            {
                serializer.serialize_str(&self.0)
            }
        }

        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                let value = <String as serde::Deserialize>::deserialize(deserializer)?;
                Self::parse(&value).map_err(serde::de::Error::custom)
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
    /// Opaque identifier for a Subthread (`sub_` + UUIDv7).
    SubthreadId,
    SUBTHREAD_ID_PREFIX
);

define_id!(
    /// Opaque identifier for a Message (`msg_` + UUIDv7).
    MessageId,
    MESSAGE_ID_PREFIX
);

define_id!(
    /// Opaque identifier for a wake turn (`turn_` + UUIDv7).
    TurnId,
    TURN_ID_PREFIX
);

define_id!(
    /// Opaque identifier for a Thread event subscription (`subscription_` + UUIDv7).
    SubscriptionId,
    SUBSCRIPTION_ID_PREFIX
);

define_id!(
    /// Opaque identifier for a tool call (`call_` + UUIDv7).
    ToolCallId,
    CALL_ID_PREFIX
);

/// Port for generating domain identifiers without reading the wall clock in domain code.
///
/// Runtime implementations inject their clock and randomness; tests can use
/// [`DeterministicIdGenerator`] for repeatable identifiers.
pub trait IdGenerator {
    /// Generate a new Bot identifier.
    fn next_bot_id(&mut self) -> BotId;
    /// Generate a new Thread identifier.
    fn next_thread_id(&mut self) -> ThreadId;
    /// Generate a new Subthread identifier.
    fn next_subthread_id(&mut self) -> SubthreadId;
    /// Generate a new Message identifier.
    fn next_message_id(&mut self) -> MessageId;
    /// Generate a new Turn identifier.
    fn next_turn_id(&mut self) -> TurnId;
    /// Generate a new Subscription identifier.
    fn next_subscription_id(&mut self) -> SubscriptionId;
    /// Generate a new ToolCall identifier.
    fn next_tool_call_id(&mut self) -> ToolCallId;
}

/// Pure deterministic [`IdGenerator`] driven by an injected timestamp and a counter.
///
/// This type never reads the system clock or entropy. Identical construction and call
/// sequences produce identical identifiers.
#[derive(Debug, Clone)]
pub struct DeterministicIdGenerator {
    unix_millis: u64,
    counter: u128,
}

impl DeterministicIdGenerator {
    /// Create a generator whose UUIDv7 timestamp component is fixed at `unix_millis`.
    pub fn new(unix_millis: u64) -> Self {
        Self {
            unix_millis,
            counter: 0,
        }
    }

    /// Change the injected timestamp used for subsequently generated identifiers.
    pub fn set_unix_millis(&mut self, unix_millis: u64) {
        self.unix_millis = unix_millis;
    }

    fn next_prefixed(&mut self, prefix: &str) -> String {
        let counter = self.counter;
        self.counter = self.counter.wrapping_add(1);
        let rand_a = ((counter >> 62) & 0x0fff) as u16;
        let rand_b = (counter & ((1_u128 << 62) - 1)) as u64;
        let uuid = format_uuid_v7(self.unix_millis, rand_a, rand_b);
        format!("{prefix}{uuid}")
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
    fn next_bot_id(&mut self) -> BotId {
        BotId::parse(self.next_prefixed(BOT_ID_PREFIX)).expect("generated BotId is valid")
    }

    fn next_thread_id(&mut self) -> ThreadId {
        ThreadId::parse(self.next_prefixed(THREAD_ID_PREFIX)).expect("generated ThreadId is valid")
    }

    fn next_subthread_id(&mut self) -> SubthreadId {
        SubthreadId::parse(self.next_prefixed(SUBTHREAD_ID_PREFIX))
            .expect("generated SubthreadId is valid")
    }

    fn next_message_id(&mut self) -> MessageId {
        MessageId::parse(self.next_prefixed(MESSAGE_ID_PREFIX))
            .expect("generated MessageId is valid")
    }

    fn next_turn_id(&mut self) -> TurnId {
        TurnId::parse(self.next_prefixed(TURN_ID_PREFIX)).expect("generated TurnId is valid")
    }

    fn next_subscription_id(&mut self) -> SubscriptionId {
        SubscriptionId::parse(self.next_prefixed(SUBSCRIPTION_ID_PREFIX))
            .expect("generated SubscriptionId is valid")
    }

    fn next_tool_call_id(&mut self) -> ToolCallId {
        ToolCallId::parse(self.next_prefixed(CALL_ID_PREFIX))
            .expect("generated ToolCallId is valid")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const VALID_UUID_V7: &str = "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b";

    #[test]
    fn ids_round_trip_with_expected_prefixes() {
        let bot = BotId::parse(format!("bot_{VALID_UUID_V7}")).expect("valid bot id");
        let thread = ThreadId::parse(format!("thr_{VALID_UUID_V7}")).expect("valid thread id");
        let subthread =
            SubthreadId::parse(format!("sub_{VALID_UUID_V7}")).expect("valid subthread id");
        let message = MessageId::parse(format!("msg_{VALID_UUID_V7}")).expect("valid message id");
        let turn = TurnId::parse(format!("turn_{VALID_UUID_V7}")).expect("valid turn id");
        let subscription = SubscriptionId::parse(format!("subscription_{VALID_UUID_V7}"))
            .expect("valid subscription id");

        assert_eq!(bot.as_str(), format!("bot_{VALID_UUID_V7}"));
        assert_eq!(thread.as_str(), format!("thr_{VALID_UUID_V7}"));
        assert_eq!(subthread.as_str(), format!("sub_{VALID_UUID_V7}"));
        assert_eq!(message.as_str(), format!("msg_{VALID_UUID_V7}"));
        assert_eq!(turn.as_str(), format!("turn_{VALID_UUID_V7}"));
        assert_eq!(
            subscription.as_str(),
            format!("subscription_{VALID_UUID_V7}")
        );
        assert_eq!(
            bot.as_str().parse::<BotId>().expect("FromStr round trip"),
            bot
        );
        assert_eq!(String::from(bot.clone()), bot.as_str());
        assert_eq!(
            subthread
                .as_str()
                .parse::<SubthreadId>()
                .expect("FromStr subthread"),
            subthread
        );
    }

    #[test]
    fn ids_reject_wrong_prefix_and_non_v7_values() {
        assert_eq!(
            BotId::parse(format!("thr_{VALID_UUID_V7}")),
            Err(IdError::WrongPrefix {
                expected: BOT_ID_PREFIX
            })
        );
        assert_eq!(
            ThreadId::parse("thr_0190a1b2-c3d4-4e5f-8a9b-0c1d2e3f4a5b"),
            Err(IdError::InvalidUuidV7)
        );
        assert_eq!(
            SubthreadId::parse(format!("thr_{VALID_UUID_V7}")),
            Err(IdError::WrongPrefix {
                expected: SUBTHREAD_ID_PREFIX
            })
        );
        assert_eq!(
            SubthreadId::parse("sub_0190a1b2-c3d4-4e5f-8a9b-0c1d2e3f4a5b"),
            Err(IdError::InvalidUuidV7)
        );
        assert_eq!(
            MessageId::parse(format!("msg_{}", VALID_UUID_V7.to_uppercase())),
            Err(IdError::InvalidUuidV7)
        );
        assert_eq!(
            TurnId::parse("turn_not-a-uuid"),
            Err(IdError::InvalidUuidV7)
        );
        assert_eq!(
            SubscriptionId::parse(format!("sub_{VALID_UUID_V7}")),
            Err(IdError::WrongPrefix {
                expected: SUBSCRIPTION_ID_PREFIX
            })
        );
        assert_eq!(
            SubscriptionId::parse("subscription_0190a1b2-c3d4-7e5f-ca9b-0c1d2e3f4a5b"),
            Err(IdError::InvalidUuidV7)
        );
    }

    #[test]
    fn deterministic_generator_uses_injected_time_and_counter() {
        let mut first = DeterministicIdGenerator::new(1_700_000_000_000);
        let mut second = DeterministicIdGenerator::new(1_700_000_000_000);

        let bot_a = first.next_bot_id();
        let bot_b = second.next_bot_id();
        let thread_a = first.next_thread_id();
        let thread_b = second.next_thread_id();

        assert_eq!(bot_a, bot_b);
        assert_eq!(thread_a, thread_b);
        assert_ne!(bot_a.as_str(), thread_a.as_str());
        assert!(bot_a.as_str().starts_with("bot_018bcfe5-6800-7")); // 1_700_000_000_000 ms.
        assert!(thread_a.as_str().starts_with("thr_"));

        let turn = first.next_turn_id();
        let subthread = first.next_subthread_id();
        let message = first.next_message_id();
        let subscription = first.next_subscription_id();
        let tool_call = first.next_tool_call_id();
        assert!(turn.as_str().starts_with("turn_"));
        assert!(subthread.as_str().starts_with("sub_"));
        assert!(message.as_str().starts_with("msg_"));
        assert!(subscription.as_str().starts_with("subscription_"));
        assert!(tool_call.as_str().starts_with("call_"));
        assert_ne!(turn, first.next_turn_id());
    }

    #[test]
    fn deterministic_generator_timestamp_change_changes_future_ids() {
        let mut generator = DeterministicIdGenerator::new(10);
        let before = generator.next_message_id();
        generator.set_unix_millis(11);
        let after = generator.next_message_id();
        assert_ne!(before, after);
        assert!(after.as_str().starts_with("msg_00000000-000b-7"));
    }
}
