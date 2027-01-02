//! Server-owned hook execution state scoped to Thread, RootTurn, or Message.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/threads.md

use crate::id::MessageId;
use crate::json::JsonValue;
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::BTreeMap;

/// Maximum UTF-8 bytes of a canonical hook-state key.
pub const HOOK_STATE_KEY_MAX_BYTES: usize = 128;
/// Maximum canonical JSON bytes of one hook-state value.
pub const HOOK_STATE_VALUE_MAX_BYTES: usize = 4096;

/// Scope of one server-owned hook execution state entry.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HookStateScope {
    /// Thread-scoped state, persisted across turns and inherited by forks.
    Thread,
    /// State for one root turn identified by its trigger message, never inherited by forks.
    RootTurn {
        /// Root-turn trigger message identifier.
        trigger_message_id: MessageId,
    },
    /// State for one canonical message, never inherited by forks.
    Message {
        /// Target canonical message identifier.
        message_id: MessageId,
    },
}

impl<'de> Deserialize<'de> for HookStateScope {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct RawScope {
            kind: String,
            #[serde(default)]
            trigger_message_id: Option<MessageId>,
            #[serde(default)]
            message_id: Option<MessageId>,
        }
        let raw = RawScope::deserialize(deserializer)?;
        match raw.kind.as_str() {
            "thread" => {
                if raw.trigger_message_id.is_some() || raw.message_id.is_some() {
                    return Err(serde::de::Error::custom(
                        "thread hook state scope must not carry a target message id",
                    ));
                }
                Ok(Self::Thread)
            }
            "root_turn" => {
                if raw.message_id.is_some() {
                    return Err(serde::de::Error::custom(
                        "root_turn hook state scope must not carry message_id",
                    ));
                }
                let trigger_message_id = raw
                    .trigger_message_id
                    .ok_or_else(|| serde::de::Error::missing_field("trigger_message_id"))?;
                Ok(Self::RootTurn { trigger_message_id })
            }
            "message" => {
                if raw.trigger_message_id.is_some() {
                    return Err(serde::de::Error::custom(
                        "message hook state scope must not carry trigger_message_id",
                    ));
                }
                let message_id = raw
                    .message_id
                    .ok_or_else(|| serde::de::Error::missing_field("message_id"))?;
                Ok(Self::Message { message_id })
            }
            other => Err(serde::de::Error::unknown_variant(
                other,
                &["thread", "root_turn", "message"],
            )),
        }
    }
}

/// One server-owned hook-state entry. Values are small canonical JSON and are
/// never projected into model inputs or stored in Message/InboxItem metadata.
#[derive(Debug, Clone, PartialEq)]
pub struct HookStateEntry {
    /// Scope owning this state entry.
    pub scope: HookStateScope,
    /// Namespaced extension key (for example `memory.last_memory_revision`).
    pub key: String,
    /// Small canonical JSON value.
    pub value: JsonValue,
}

impl HookStateEntry {
    /// Construct and validate one hook-state entry.
    pub fn new(
        scope: HookStateScope,
        key: impl Into<String>,
        value: JsonValue,
    ) -> Result<Self, String> {
        let entry = Self {
            scope,
            key: key.into(),
            value,
        };
        entry.validate()?;
        Ok(entry)
    }

    /// Validate key syntax, value shape, and bounded canonical JSON size.
    pub fn validate(&self) -> Result<(), String> {
        validate_hook_state_key(&self.key)?;
        validate_hook_state_value(&self.value)
    }
}

/// Validate a namespaced hook-state key such as `memory.last_memory_revision`.
pub fn validate_hook_state_key(key: &str) -> Result<(), String> {
    if key.is_empty() {
        return Err("hook state key must not be empty".to_owned());
    }
    if key.len() > HOOK_STATE_KEY_MAX_BYTES {
        return Err(format!(
            "hook state key exceeds {HOOK_STATE_KEY_MAX_BYTES} bytes"
        ));
    }
    let mut segments = key.split('.');
    let first = segments.next().unwrap_or("");
    if first.is_empty() {
        return Err("hook state key must be namespaced with a non-empty prefix".to_owned());
    }
    let mut count = 1;
    for segment in segments {
        count += 1;
        if segment.is_empty() {
            return Err("hook state key must not contain empty segments".to_owned());
        }
        if !segment
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-'))
        {
            return Err("hook state key contains invalid characters".to_owned());
        }
    }
    if count < 2 {
        return Err("hook state key must be namespaced with a dot".to_owned());
    }
    if !first
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-'))
    {
        return Err("hook state key contains invalid characters".to_owned());
    }
    Ok(())
}

/// Validate a hook-state value: bounded canonical JSON without floats.
pub fn validate_hook_state_value(value: &JsonValue) -> Result<(), String> {
    match value {
        JsonValue::Null | JsonValue::Float(_) => {
            return Err(
                "hook state value must be canonical JSON without null or float values".to_owned(),
            );
        }
        _ => {}
    }
    let size = canonical_json_size(value)?;
    if size > HOOK_STATE_VALUE_MAX_BYTES {
        return Err(format!(
            "hook state value exceeds {HOOK_STATE_VALUE_MAX_BYTES} canonical JSON bytes"
        ));
    }
    Ok(())
}

fn escaped_string_size(text: &str) -> usize {
    let mut size = 2;
    for ch in text.chars() {
        size += match ch {
            '"' | '\\' => 2,
            '\u{08}' | '\u{0c}' | '\n' | '\r' | '\t' => 2,
            ch if ch.is_control() => 6,
            ch => ch.len_utf8(),
        };
    }
    size
}

fn canonical_json_size(value: &JsonValue) -> Result<usize, String> {
    Ok(match value {
        JsonValue::Null => {
            return Err("hook state value must not contain null values".to_owned());
        }
        JsonValue::Bool(true) => 4,
        JsonValue::Bool(false) => 5,
        JsonValue::Integer(value) => value.to_string().len(),
        JsonValue::Unsigned(value) => value.to_string().len(),
        JsonValue::Float(_) => {
            return Err("hook state value must not contain floats".to_owned());
        }
        JsonValue::String(value) => escaped_string_size(value),
        JsonValue::Array(items) => {
            let mut size = 2;
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    size += 1;
                }
                size += canonical_json_size(item)?;
            }
            size
        }
        JsonValue::Object(map) => {
            let mut size = 2;
            for (index, (key, item)) in map.iter().enumerate() {
                if index > 0 {
                    size += 1;
                }
                size += escaped_string_size(key) + 1 + canonical_json_size(item)?;
            }
            size
        }
    })
}

/// Snapshot/store of server-owned hook execution state grouped by scope.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct HookStateSnapshot {
    entries: BTreeMap<HookStateScope, BTreeMap<String, JsonValue>>,
}

impl HookStateSnapshot {
    /// Construct an empty snapshot.
    pub fn new() -> Self {
        Self::default()
    }

    /// Read one state value by scope and key.
    pub fn get(&self, scope: &HookStateScope, key: &str) -> Option<&JsonValue> {
        self.entries.get(scope).and_then(|map| map.get(key))
    }

    /// Read one Thread-scope value.
    pub fn thread_value(&self, key: &str) -> Option<&JsonValue> {
        self.get(&HookStateScope::Thread, key)
    }

    /// Read one RootTurn-scope value for the given trigger message.
    pub fn root_value(&self, trigger: &MessageId, key: &str) -> Option<&JsonValue> {
        self.get(
            &HookStateScope::RootTurn {
                trigger_message_id: trigger.clone(),
            },
            key,
        )
    }

    /// Read one Message-scope value for the given message.
    pub fn message_value(&self, message_id: &MessageId, key: &str) -> Option<&JsonValue> {
        self.get(
            &HookStateScope::Message {
                message_id: message_id.clone(),
            },
            key,
        )
    }

    /// Insert or replace one state value.
    pub fn insert(&mut self, scope: HookStateScope, key: String, value: JsonValue) {
        self.entries.entry(scope).or_default().insert(key, value);
    }

    /// Insert or replace a validated entry.
    pub fn insert_entry(&mut self, entry: HookStateEntry) {
        self.insert(entry.scope, entry.key, entry.value);
    }

    /// Whether the snapshot has no state.
    pub fn is_empty(&self) -> bool {
        self.entries.values().all(BTreeMap::is_empty)
    }

    /// Iterate all entries in deterministic scope/key order.
    pub fn iter(&self) -> impl Iterator<Item = HookStateEntry> + '_ {
        self.entries.iter().flat_map(|(scope, map)| {
            map.iter().map(move |(key, value)| HookStateEntry {
                scope: scope.clone(),
                key: key.clone(),
                value: value.clone(),
            })
        })
    }

    /// Collect only Thread-scope entries (used by fork inheritance).
    pub fn thread_entries(&self) -> Vec<HookStateEntry> {
        self.entries
            .get(&HookStateScope::Thread)
            .map(|map| {
                map.iter()
                    .map(|(key, value)| HookStateEntry {
                        scope: HookStateScope::Thread,
                        key: key.clone(),
                        value: value.clone(),
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Insert all Thread-scope entries from another snapshot (fork copy).
    pub fn inherit_thread_scope(&mut self, source: &HookStateSnapshot) {
        for entry in source.thread_entries() {
            self.insert_entry(entry);
        }
    }
}
