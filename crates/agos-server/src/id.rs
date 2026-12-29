//! Runtime identifier generation using prefixed UUIDv7 values.
//!
//! Spec: docs/architecture/threads.md

use agos_domain::{
    BOT_ID_PREFIX, BotId, CALL_ID_PREFIX, IdGenerator, MESSAGE_ID_PREFIX, MessageId,
    SUBSCRIPTION_ID_PREFIX, SUBTHREAD_ID_PREFIX, SubscriptionId, SubthreadId, THREAD_ID_PREFIX,
    TURN_ID_PREFIX, ThreadId, ToolCallId, TurnId,
};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

/// Production ID generator producing prefixed UUIDv7 identifiers.
///
/// The random/sequence component is seeded from process identity and current
/// time so restarts do not repeat IDs, while the UUIDv7 timestamp reflects the
/// current wall clock.
pub struct SystemIdGenerator {
    counter: u128,
}

impl SystemIdGenerator {
    /// Construct a generator with process-unique initial entropy.
    pub fn new() -> Self {
        let seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        let pid = u128::from(std::process::id());
        Self {
            counter: (pid << 70) ^ seed,
        }
    }

    fn next_prefixed(&mut self, prefix: &str) -> String {
        let unix_millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
            .unwrap_or(0);
        let counter = self.counter;
        self.counter = self.counter.wrapping_add(1);
        let rand_a = u16::try_from((counter >> 62) & 0x0fff).unwrap_or(0);
        let rand_b = (counter & ((1_u128 << 62) - 1)) as u64;
        format!("{prefix}{}", format_uuid_v7(unix_millis, rand_a, rand_b))
    }
}

impl Default for SystemIdGenerator {
    fn default() -> Self {
        Self::new()
    }
}

/// Shared deterministic-injectable generator wrapper.
///
/// The kernel and the event hub can each own a `Box<dyn IdGenerator + Send>`
/// while drawing from one injected generator instance.
pub(crate) struct SharedIdGenerator {
    inner: Arc<Mutex<Box<dyn IdGenerator + Send>>>,
}

impl SharedIdGenerator {
    /// Wrap a shared generator source.
    pub(crate) fn new(inner: Arc<Mutex<Box<dyn IdGenerator + Send>>>) -> Self {
        Self { inner }
    }

    fn lock(&self) -> MutexGuard<'_, Box<dyn IdGenerator + Send>> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl IdGenerator for SharedIdGenerator {
    fn next_bot_id(&mut self) -> BotId {
        self.lock().next_bot_id()
    }

    fn next_thread_id(&mut self) -> ThreadId {
        self.lock().next_thread_id()
    }

    fn next_subthread_id(&mut self) -> SubthreadId {
        self.lock().next_subthread_id()
    }

    fn next_message_id(&mut self) -> MessageId {
        self.lock().next_message_id()
    }

    fn next_turn_id(&mut self) -> TurnId {
        self.lock().next_turn_id()
    }

    fn next_subscription_id(&mut self) -> SubscriptionId {
        self.lock().next_subscription_id()
    }

    fn next_tool_call_id(&mut self) -> ToolCallId {
        self.lock().next_tool_call_id()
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
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

impl IdGenerator for SystemIdGenerator {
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
