//! Manual JSON codecs between domain types and stored payload text.
//!
//! Spec: docs/architecture/persistence.md
//!
//! Wire field names match the domain payload shapes documented in
//! `docs/architecture/persistence.md`.

use crate::error::StorageError;
use crate::json;
use agos_domain::events::{
    BotCreatedPayload, BotDeletedPayload, BotPluginRegisteredPayload, BotPluginUnregisteredPayload,
    ExecutionInterruptedPayload, InboxCancelReason, InboxCancelledPayload, InboxDeliveredPayload,
    InboxDeliveryChangedPayload, InboxEnqueuedPayload, JobBackgroundedPayload, JobCompletedPayload,
    JobStartedPayload, JobWaitConsumedPayload, ModelFailedPayload, ModelRequestedPayload,
    ModelRespondedPayload, StepCheckpointedPayload, ThreadCreatedPayload, ThreadDeletedPayload,
    ThreadForkedPayload, ThreadTerminatedPayload, ToolCallCompletedPayload, ToolCallFailedPayload,
    ToolCallStartedPayload, ToolCompletedStatus, ToolProgressPayload, TurnBlockStartedPayload,
    TurnCompletedPayload, TurnFailedPayload, TurnResumedPayload, TurnStartedPayload,
    TurnTextDeltaPayload,
};
use agos_domain::{
    BotPluginRegistration, ContentBlock, CoreHookExecution, CoreHookOutcome, CoreHookOwner,
    CoreHookScope, CoreHookStage, CorePermissionsState, CoreThreadState, CoreToolUnavailableState,
    Delivery, EventKind, EventPayload, FinishReason, InboxItem, ItemType, JobSnapshot, JobStatus,
    JobType, JsonValue, Message, MessageId, MessageSource, PluginId, PluginVersion, Provenance,
    SegmentId, SpecialBlock, TerminalErrorRef, ThreadCoreStateUpdatedPayload, ThreadId,
    ThreadOrigin, Timestamp, ToolCallId, ToolUnavailableStatus, TurnId,
    validate_special_inbox_item, validate_special_message,
};
use std::collections::BTreeMap;

fn object(entries: Vec<(&str, JsonValue)>) -> JsonValue {
    let mut map = BTreeMap::new();
    for (key, value) in entries {
        map.insert(key.to_owned(), value);
    }
    JsonValue::Object(map)
}

fn s(value: &str) -> JsonValue {
    JsonValue::String(value.to_owned())
}

fn opt_s(value: &Option<String>) -> JsonValue {
    match value {
        Some(value) => s(value),
        None => JsonValue::Null,
    }
}

fn id_value(value: &str) -> JsonValue {
    s(value)
}

fn opt_id<T: ToString>(value: &Option<T>) -> JsonValue {
    match value {
        Some(value) => s(&value.to_string()),
        None => JsonValue::Null,
    }
}

fn ensure_object_fields(
    value: &JsonValue,
    allowed: &[&str],
    label: &str,
) -> Result<(), StorageError> {
    let JsonValue::Object(map) = value else {
        return Err(StorageError::InvalidEvent(format!(
            "{label} must be a JSON object"
        )));
    };
    for key in map.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(StorageError::InvalidEvent(format!(
                "unknown {label} field {key:?}"
            )));
        }
    }
    Ok(())
}

fn encode_plugin_version(version: &PluginVersion) -> JsonValue {
    object(vec![
        ("major", JsonValue::Unsigned(u64::from(version.major))),
        ("minor", JsonValue::Unsigned(u64::from(version.minor))),
        ("patch", JsonValue::Unsigned(u64::from(version.patch))),
    ])
}

fn decode_plugin_version(value: &JsonValue) -> Result<PluginVersion, StorageError> {
    ensure_object_fields(value, &["major", "minor", "patch"], "plugin version")?;
    let major = u64_field(value, "major")?;
    let minor = u64_field(value, "minor")?;
    let patch = u64_field(value, "patch")?;
    let to_u16 = |value: u64, name: &str| {
        u16::try_from(value)
            .map_err(|_| StorageError::InvalidEvent(format!("plugin version {name} overflow")))
    };
    Ok(PluginVersion::new(
        to_u16(major, "major")?,
        to_u16(minor, "minor")?,
        to_u16(patch, "patch")?,
    ))
}

fn encode_plugin_registration(reg: &BotPluginRegistration) -> JsonValue {
    object(vec![
        ("plugin_id", s(reg.plugin_id.as_str())),
        ("version", encode_plugin_version(&reg.version)),
        ("config", reg.config.clone()),
    ])
}

fn decode_plugin_registration(value: &JsonValue) -> Result<BotPluginRegistration, StorageError> {
    ensure_object_fields(
        value,
        &["plugin_id", "version", "config"],
        "bot plugin registration",
    )?;
    let plugin_id = PluginId::new(str_field(value, "plugin_id")?)
        .map_err(|error| StorageError::InvalidEvent(error.to_string()))?;
    let version = decode_plugin_version(field(value, "version")?)?;
    let config = field(value, "config")?.clone();
    let reg = BotPluginRegistration::new(plugin_id, version, config);
    reg.validate().map_err(StorageError::InvalidEvent)?;
    Ok(reg)
}

fn encode_core_hook_scope(scope: &CoreHookScope) -> JsonValue {
    match scope {
        CoreHookScope::Thread => object(vec![("kind", s("thread"))]),
        CoreHookScope::RootTurn { trigger_message_id } => object(vec![
            ("kind", s("root_turn")),
            ("trigger_message_id", id_value(trigger_message_id.as_str())),
        ]),
        CoreHookScope::Message { message_id } => object(vec![
            ("kind", s("message")),
            ("message_id", id_value(message_id.as_str())),
        ]),
    }
}

fn decode_core_hook_scope(value: &JsonValue) -> Result<CoreHookScope, StorageError> {
    let kind = str_field(value, "kind")?;
    match kind.as_str() {
        "thread" => {
            ensure_object_fields(value, &["kind"], "thread core hook scope")?;
            Ok(CoreHookScope::Thread)
        }
        "root_turn" => {
            ensure_object_fields(
                value,
                &["kind", "trigger_message_id"],
                "root_turn core hook scope",
            )?;
            Ok(CoreHookScope::RootTurn {
                trigger_message_id: parse_message_id(
                    field(value, "trigger_message_id")?,
                    "trigger_message_id",
                )?,
            })
        }
        "message" => {
            ensure_object_fields(value, &["kind", "message_id"], "message core hook scope")?;
            Ok(CoreHookScope::Message {
                message_id: parse_message_id(field(value, "message_id")?, "message_id")?,
            })
        }
        other => Err(StorageError::InvalidEvent(format!(
            "unknown core hook scope kind {other:?}"
        ))),
    }
}

fn decode_core_hook_stage(value: &str) -> Result<CoreHookStage, StorageError> {
    match value {
        "thread_init" => Ok(CoreHookStage::ThreadInit),
        "fork_init" => Ok(CoreHookStage::ForkInit),
        "first_model_request" => Ok(CoreHookStage::FirstModelRequest),
        "restart_recovery" => Ok(CoreHookStage::RestartRecovery),
        "turn_settled" => Ok(CoreHookStage::TurnSettled),
        "thread_closed" => Ok(CoreHookStage::ThreadClosed),
        "inbox_delivered" => Ok(CoreHookStage::InboxDelivered),
        other => Err(StorageError::InvalidEvent(format!(
            "unknown core hook stage {other:?}"
        ))),
    }
}

fn decode_core_hook_outcome(value: &str) -> Result<CoreHookOutcome, StorageError> {
    match value {
        "empty" => Ok(CoreHookOutcome::Empty),
        "appended" => Ok(CoreHookOutcome::Appended),
        "gate_proceed" => Ok(CoreHookOutcome::GateProceed),
        "gate_pending" => Ok(CoreHookOutcome::GatePending),
        "observed" => Ok(CoreHookOutcome::Observed),
        "failed" => Ok(CoreHookOutcome::Failed),
        other => Err(StorageError::InvalidEvent(format!(
            "unknown core hook outcome {other:?}"
        ))),
    }
}

fn encode_core_hook_owner(owner: &CoreHookOwner) -> JsonValue {
    match owner {
        CoreHookOwner::Core { stage } => {
            object(vec![("kind", s("core")), ("stage", s(stage.as_str()))])
        }
        CoreHookOwner::Plugin { plugin_id } => {
            object(vec![("kind", s("plugin")), ("plugin_id", s(plugin_id))])
        }
    }
}

fn decode_core_hook_owner(value: &JsonValue) -> Result<CoreHookOwner, StorageError> {
    let kind = str_field(value, "kind")?;
    match kind.as_str() {
        "core" => {
            ensure_object_fields(value, &["kind", "stage"], "core hook owner")?;
            Ok(CoreHookOwner::Core {
                stage: decode_core_hook_stage(&str_field(value, "stage")?)?,
            })
        }
        "plugin" => {
            ensure_object_fields(value, &["kind", "plugin_id"], "plugin hook owner")?;
            let plugin_id = str_field(value, "plugin_id")?;
            PluginId::new(plugin_id.clone())
                .map_err(|error| StorageError::InvalidEvent(error.to_string()))?;
            Ok(CoreHookOwner::Plugin { plugin_id })
        }
        other => Err(StorageError::InvalidEvent(format!(
            "unknown core hook owner kind {other:?}"
        ))),
    }
}

fn encode_core_hook_execution(execution: &CoreHookExecution) -> JsonValue {
    object(vec![
        ("scope", encode_core_hook_scope(&execution.scope)),
        ("owner", encode_core_hook_owner(&execution.owner)),
        ("stage", s(execution.stage.as_str())),
        (
            "occurrence",
            JsonValue::Unsigned(u64::from(execution.occurrence)),
        ),
        ("outcome", s(execution.outcome.as_str())),
        (
            "block_ids",
            JsonValue::Array(
                execution
                    .block_ids
                    .iter()
                    .map(|id| s(id.as_str()))
                    .collect(),
            ),
        ),
    ])
}

fn decode_core_hook_execution(value: &JsonValue) -> Result<CoreHookExecution, StorageError> {
    ensure_object_fields(
        value,
        &[
            "scope",
            "owner",
            "stage",
            "occurrence",
            "outcome",
            "block_ids",
        ],
        "thread.hook_executed",
    )?;
    let scope = decode_core_hook_scope(field(value, "scope")?)?;
    let owner = decode_core_hook_owner(field(value, "owner")?)?;
    let stage = decode_core_hook_stage(&str_field(value, "stage")?)?;
    let occurrence = u32_field(value, "occurrence")?;
    let outcome = decode_core_hook_outcome(&str_field(value, "outcome")?)?;
    let block_ids = array_field(value, "block_ids")?
        .iter()
        .map(|item| parse_message_id(item, "block_ids"))
        .collect::<Result<Vec<_>, _>>()?;
    CoreHookExecution::new(scope, owner, stage, occurrence, outcome, block_ids)
        .map_err(StorageError::InvalidEvent)
}

fn encode_core_thread_state(state: &CoreThreadState) -> JsonValue {
    let mut map = BTreeMap::new();
    if let Some(permissions) = &state.permissions {
        map.insert(
            "permissions".to_owned(),
            object(vec![
                (
                    "allowed",
                    JsonValue::Array(permissions.allowed.iter().map(|name| s(name)).collect()),
                ),
                ("applied", JsonValue::Bool(permissions.applied)),
                (
                    "forbidden",
                    JsonValue::Array(permissions.forbidden.iter().map(|name| s(name)).collect()),
                ),
            ]),
        );
    }
    if let Some(unavailable) = &state.tool_unavailable {
        map.insert(
            "tool_unavailable".to_owned(),
            object(vec![
                ("digest", s(&unavailable.digest)),
                ("status", s(unavailable.status.as_str())),
                (
                    "tools",
                    JsonValue::Array(unavailable.tools.iter().map(|name| s(name)).collect()),
                ),
            ]),
        );
    }
    if !state.error_context_attached.is_empty() {
        map.insert(
            "error_context_attached".to_owned(),
            JsonValue::Object(
                state
                    .error_context_attached
                    .iter()
                    .map(|(user, context)| {
                        (
                            user.as_str().to_owned(),
                            JsonValue::String(context.as_str().to_owned()),
                        )
                    })
                    .collect(),
            ),
        );
    }
    if !state.restart_recovery.is_empty() {
        map.insert(
            "restart_recovery".to_owned(),
            JsonValue::Object(
                state
                    .restart_recovery
                    .iter()
                    .map(|(trigger, count)| {
                        (
                            trigger.as_str().to_owned(),
                            JsonValue::Unsigned(u64::from(*count)),
                        )
                    })
                    .collect(),
            ),
        );
    }
    JsonValue::Object(map)
}

fn decode_core_thread_state(value: &JsonValue) -> Result<CoreThreadState, StorageError> {
    let JsonValue::Object(map) = value else {
        return Err(StorageError::InvalidEvent(
            "core state must be a JSON object".to_owned(),
        ));
    };
    for key in map.keys() {
        if !matches!(
            key.as_str(),
            "permissions" | "tool_unavailable" | "error_context_attached" | "restart_recovery"
        ) {
            return Err(StorageError::InvalidEvent(format!(
                "unknown core state field {key:?}"
            )));
        }
    }
    let permissions = match map.get("permissions") {
        None => None,
        Some(value) => {
            ensure_object_fields(
                value,
                &["allowed", "applied", "forbidden"],
                "core permissions",
            )?;
            let parse_names = |name: &str| -> Result<Vec<String>, StorageError> {
                array_field(value, name)?
                    .iter()
                    .map(|item| match item {
                        JsonValue::String(text) => Ok(text.clone()),
                        _ => Err(StorageError::InvalidEvent(format!(
                            "core permissions {name} must contain strings"
                        ))),
                    })
                    .collect()
            };
            Some(CorePermissionsState {
                allowed: parse_names("allowed")?,
                forbidden: parse_names("forbidden")?,
                applied: bool_field(value, "applied")?,
            })
        }
    };
    let tool_unavailable = match map.get("tool_unavailable") {
        None => None,
        Some(value) => {
            ensure_object_fields(
                value,
                &["digest", "status", "tools"],
                "core tool_unavailable",
            )?;
            let status = match str_field(value, "status")?.as_str() {
                "unavailable" => ToolUnavailableStatus::Unavailable,
                "available" => ToolUnavailableStatus::Available,
                other => {
                    return Err(StorageError::InvalidEvent(format!(
                        "invalid core tool_unavailable status {other:?}"
                    )));
                }
            };
            let tools = array_field(value, "tools")?
                .iter()
                .map(|item| match item {
                    JsonValue::String(text) => Ok(text.clone()),
                    _ => Err(StorageError::InvalidEvent(
                        "core tool_unavailable tools must be strings".to_owned(),
                    )),
                })
                .collect::<Result<Vec<_>, _>>()?;
            Some(CoreToolUnavailableState {
                status,
                tools,
                digest: str_field(value, "digest")?,
            })
        }
    };
    let mut error_context_attached = BTreeMap::new();
    if let Some(value) = map.get("error_context_attached") {
        let JsonValue::Object(entries) = value else {
            return Err(StorageError::InvalidEvent(
                "core error_context_attached must be an object".to_owned(),
            ));
        };
        for (user, context) in entries {
            let JsonValue::String(context) = context else {
                return Err(StorageError::InvalidEvent(
                    "core error_context_attached values must be message ids".to_owned(),
                ));
            };
            error_context_attached.insert(
                parse_message_id(&JsonValue::String(user.clone()), "error_context_attached")?,
                parse_message_id(
                    &JsonValue::String(context.clone()),
                    "error_context_attached",
                )?,
            );
        }
    }
    let mut restart_recovery = BTreeMap::new();
    if let Some(value) = map.get("restart_recovery") {
        let JsonValue::Object(entries) = value else {
            return Err(StorageError::InvalidEvent(
                "core restart_recovery must be an object".to_owned(),
            ));
        };
        for (trigger, count) in entries {
            let count = match count {
                JsonValue::Unsigned(value) => u32::try_from(*value).map_err(|_| {
                    StorageError::InvalidEvent("core restart_recovery count overflow".to_owned())
                })?,
                JsonValue::Integer(value) if *value >= 0 => {
                    u32::try_from(*value).map_err(|_| {
                        StorageError::InvalidEvent(
                            "core restart_recovery count overflow".to_owned(),
                        )
                    })?
                }
                _ => {
                    return Err(StorageError::InvalidEvent(
                        "core restart_recovery count must be an integer".to_owned(),
                    ));
                }
            };
            restart_recovery.insert(
                parse_message_id(&JsonValue::String(trigger.clone()), "restart_recovery")?,
                count,
            );
        }
    }
    let state = CoreThreadState {
        permissions,
        tool_unavailable,
        error_context_attached,
        restart_recovery,
    };
    state.validate().map_err(StorageError::InvalidEvent)?;
    Ok(state)
}

pub(crate) fn encode_core_thread_state_value(state: &CoreThreadState) -> JsonValue {
    encode_core_thread_state(state)
}

pub(crate) fn decode_core_thread_state_value(
    value: &JsonValue,
) -> Result<CoreThreadState, StorageError> {
    decode_core_thread_state(value)
}

fn field<'a>(value: &'a JsonValue, name: &str) -> Result<&'a JsonValue, StorageError> {
    let JsonValue::Object(map) = value else {
        return Err(StorageError::Json("expected JSON object".to_owned()));
    };
    map.get(name)
        .ok_or_else(|| StorageError::Json(format!("missing field {name:?}")))
}

fn opt_field<'a>(value: &'a JsonValue, name: &str) -> Result<Option<&'a JsonValue>, StorageError> {
    let JsonValue::Object(map) = value else {
        return Err(StorageError::Json("expected JSON object".to_owned()));
    };
    match map.get(name) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(value) => Ok(Some(value)),
    }
}

fn as_str<'a>(value: &'a JsonValue, name: &str) -> Result<&'a str, StorageError> {
    match value {
        JsonValue::String(value) => Ok(value),
        _ => Err(StorageError::Json(format!(
            "field {name:?} must be a string"
        ))),
    }
}

fn str_field(value: &JsonValue, name: &str) -> Result<String, StorageError> {
    Ok(as_str(field(value, name)?, name)?.to_owned())
}

fn parse_thread_origin(value: &JsonValue) -> Result<ThreadOrigin, StorageError> {
    let JsonValue::String(raw) = value else {
        return Err(StorageError::InvalidEvent(
            "thread origin must be a string".to_owned(),
        ));
    };
    ThreadOrigin::parse(raw)
        .ok_or_else(|| StorageError::InvalidEvent(format!("invalid thread origin {raw:?}")))
}

fn opt_str_field(value: &JsonValue, name: &str) -> Result<Option<String>, StorageError> {
    match opt_field(value, name)? {
        Some(field) => Ok(Some(as_str(field, name)?.to_owned())),
        None => Ok(None),
    }
}

fn bool_field(value: &JsonValue, name: &str) -> Result<bool, StorageError> {
    match field(value, name)? {
        JsonValue::Bool(value) => Ok(*value),
        _ => Err(StorageError::Json(format!(
            "field {name:?} must be a boolean"
        ))),
    }
}

fn opt_bool_field(value: &JsonValue, name: &str) -> Result<Option<bool>, StorageError> {
    match opt_field(value, name)? {
        Some(JsonValue::Bool(value)) => Ok(Some(*value)),
        Some(_) => Err(StorageError::Json(format!(
            "field {name:?} must be a boolean"
        ))),
        None => Ok(None),
    }
}

fn u64_field(value: &JsonValue, name: &str) -> Result<u64, StorageError> {
    match field(value, name)? {
        JsonValue::Integer(value) if *value >= 0 => Ok(*value as u64),
        JsonValue::Unsigned(value) => Ok(*value),
        _ => Err(StorageError::Json(format!(
            "field {name:?} must be an unsigned integer"
        ))),
    }
}

fn u32_field(value: &JsonValue, name: &str) -> Result<u32, StorageError> {
    let raw = u64_field(value, name)?;
    u32::try_from(raw).map_err(|_| StorageError::Json(format!("field {name:?} exceeds u32")))
}

fn u8_field(value: &JsonValue, name: &str) -> Result<u8, StorageError> {
    let raw = u64_field(value, name)?;
    u8::try_from(raw).map_err(|_| StorageError::Json(format!("field {name:?} exceeds u8")))
}

fn array_field<'a>(value: &'a JsonValue, name: &str) -> Result<&'a [JsonValue], StorageError> {
    match field(value, name)? {
        JsonValue::Array(values) => Ok(values),
        _ => Err(StorageError::Json(format!(
            "field {name:?} must be an array"
        ))),
    }
}

fn opt_array_field<'a>(value: &'a JsonValue, name: &str) -> Result<&'a [JsonValue], StorageError> {
    match opt_field(value, name)? {
        Some(JsonValue::Array(values)) => Ok(values),
        None => Ok(&[]),
        Some(_) => Err(StorageError::Json(format!(
            "field {name:?} must be an array"
        ))),
    }
}

fn parse_thread_id(value: &JsonValue, name: &str) -> Result<ThreadId, StorageError> {
    ThreadId::parse(as_str(value, name)?)
        .map_err(|error| StorageError::InvalidEvent(format!("invalid {name}: {error}")))
}

fn parse_message_id(value: &JsonValue, name: &str) -> Result<MessageId, StorageError> {
    MessageId::parse(as_str(value, name)?)
        .map_err(|error| StorageError::InvalidEvent(format!("invalid {name}: {error}")))
}

fn parse_turn_id(value: &JsonValue, name: &str) -> Result<TurnId, StorageError> {
    TurnId::parse(as_str(value, name)?)
        .map_err(|error| StorageError::InvalidEvent(format!("invalid {name}: {error}")))
}

fn parse_call_id(value: &JsonValue, name: &str) -> Result<ToolCallId, StorageError> {
    ToolCallId::parse(as_str(value, name)?)
        .map_err(|error| StorageError::InvalidEvent(format!("invalid {name}: {error}")))
}

fn parse_segment_id(value: &JsonValue, name: &str) -> Result<SegmentId, StorageError> {
    SegmentId::parse(as_str(value, name)?)
        .map_err(|error| StorageError::InvalidEvent(format!("invalid {name}: {error}")))
}

fn parse_thread_field(value: &JsonValue, name: &str) -> Result<ThreadId, StorageError> {
    parse_thread_id(field(value, name)?, name)
}

fn parse_opt_segment_field(
    value: &JsonValue,
    name: &str,
) -> Result<Option<SegmentId>, StorageError> {
    match opt_field(value, name)? {
        Some(field) => Ok(Some(parse_segment_id(field, name)?)),
        None => Ok(None),
    }
}

fn parse_opt_thread_field(value: &JsonValue, name: &str) -> Result<Option<ThreadId>, StorageError> {
    match opt_field(value, name)? {
        Some(field) => Ok(Some(parse_thread_id(field, name)?)),
        None => Ok(None),
    }
}

fn parse_opt_message_field(
    value: &JsonValue,
    name: &str,
) -> Result<Option<MessageId>, StorageError> {
    match opt_field(value, name)? {
        Some(field) => Ok(Some(parse_message_id(field, name)?)),
        None => Ok(None),
    }
}

fn timestamp_field(value: &JsonValue, name: &str) -> Result<Timestamp, StorageError> {
    Ok(Timestamp::from_unix_millis(u64_field(value, name)?))
}

/// Encode an `ItemType` as a wire string.
pub(crate) fn item_type_str(item_type: ItemType) -> &'static str {
    match item_type {
        ItemType::User => "user",
        ItemType::Synthetic => "synthetic",
    }
}

/// Decode an `ItemType` from its wire string.
fn parse_item_type(value: &JsonValue, name: &str) -> Result<ItemType, StorageError> {
    match as_str(value, name)? {
        "user" => Ok(ItemType::User),
        "synthetic" => Ok(ItemType::Synthetic),
        other => Err(StorageError::InvalidEvent(format!(
            "invalid {name} {other:?}"
        ))),
    }
}

/// Encode a `Delivery` as a wire string.
pub(crate) fn delivery_str(delivery: Delivery) -> &'static str {
    match delivery {
        Delivery::Steer => "steer",
        Delivery::Queue => "queue",
    }
}

fn parse_delivery(value: &JsonValue, name: &str) -> Result<Delivery, StorageError> {
    match as_str(value, name)? {
        "steer" => Ok(Delivery::Steer),
        "queue" => Ok(Delivery::Queue),
        other => Err(StorageError::InvalidEvent(format!(
            "invalid {name} {other:?}"
        ))),
    }
}

fn encode_message_source(source: &MessageSource) -> JsonValue {
    match source {
        MessageSource::User => object(vec![("kind", s("user"))]),
        MessageSource::Client { client_id } => {
            object(vec![("kind", s("client")), ("client_id", s(client_id))])
        }
        MessageSource::Model => object(vec![("kind", s("model"))]),
        MessageSource::Tool { name } => object(vec![("kind", s("tool")), ("name", s(name))]),
        MessageSource::Memory => object(vec![("kind", s("memory"))]),
        MessageSource::Timer { timer_id } => {
            object(vec![("kind", s("timer")), ("timer_id", s(timer_id))])
        }
        MessageSource::Webhook { webhook_id } => {
            object(vec![("kind", s("webhook")), ("webhook_id", s(webhook_id))])
        }
        MessageSource::Subthread { thread_id } => object(vec![
            ("kind", s("subthread")),
            ("thread_id", id_value(thread_id.as_str())),
        ]),
        MessageSource::System => object(vec![("kind", s("system"))]),
        MessageSource::Plugin { plugin_id } => {
            object(vec![("kind", s("plugin")), ("plugin_id", s(plugin_id))])
        }
    }
}

fn decode_message_source(value: &JsonValue) -> Result<MessageSource, StorageError> {
    match str_field(value, "kind")?.as_str() {
        "user" => Ok(MessageSource::User),
        "client" => Ok(MessageSource::Client {
            client_id: str_field(value, "client_id")?,
        }),
        "model" => Ok(MessageSource::Model),
        "tool" => Ok(MessageSource::Tool {
            name: str_field(value, "name")?,
        }),
        "memory" => Ok(MessageSource::Memory),
        "timer" => Ok(MessageSource::Timer {
            timer_id: str_field(value, "timer_id")?,
        }),
        "webhook" => Ok(MessageSource::Webhook {
            webhook_id: str_field(value, "webhook_id")?,
        }),
        "subthread" => Ok(MessageSource::Subthread {
            thread_id: parse_thread_field(value, "thread_id")?,
        }),
        "system" => Ok(MessageSource::System),
        "plugin" => {
            let plugin_id = str_field(value, "plugin_id")?.to_owned();
            PluginId::new(plugin_id.clone())
                .map_err(|error| StorageError::InvalidEvent(error.to_string()))?;
            Ok(MessageSource::Plugin { plugin_id })
        }
        other => Err(StorageError::InvalidEvent(format!(
            "invalid message source kind {other:?}"
        ))),
    }
}

fn encode_provenance(provenance: &Provenance) -> JsonValue {
    match provenance {
        Provenance::User => object(vec![("kind", s("user"))]),
        Provenance::Client { client_id } => {
            object(vec![("kind", s("client")), ("client_id", s(client_id))])
        }
        Provenance::Model { driver, model } => object(vec![
            ("kind", s("model")),
            ("driver", s(driver)),
            ("model", s(model)),
        ]),
        Provenance::Tool { name } => object(vec![("kind", s("tool")), ("name", s(name))]),
        Provenance::Memory => object(vec![("kind", s("memory"))]),
        Provenance::Timer { timer_id } => {
            object(vec![("kind", s("timer")), ("timer_id", s(timer_id))])
        }
        Provenance::Webhook { webhook_id } => {
            object(vec![("kind", s("webhook")), ("webhook_id", s(webhook_id))])
        }
        Provenance::Subthread { thread_id } => object(vec![
            ("kind", s("subthread")),
            ("thread_id", id_value(thread_id.as_str())),
        ]),
        Provenance::System => object(vec![("kind", s("system"))]),
        Provenance::Plugin { plugin_id } => {
            object(vec![("kind", s("plugin")), ("plugin_id", s(plugin_id))])
        }
    }
}

fn decode_provenance(value: &JsonValue) -> Result<Provenance, StorageError> {
    match str_field(value, "kind")?.as_str() {
        "user" => Ok(Provenance::User),
        "client" => Ok(Provenance::Client {
            client_id: str_field(value, "client_id")?,
        }),
        "model" => Ok(Provenance::Model {
            driver: str_field(value, "driver")?,
            model: str_field(value, "model")?,
        }),
        "tool" => Ok(Provenance::Tool {
            name: str_field(value, "name")?,
        }),
        "memory" => Ok(Provenance::Memory),
        "timer" => Ok(Provenance::Timer {
            timer_id: str_field(value, "timer_id")?,
        }),
        "webhook" => Ok(Provenance::Webhook {
            webhook_id: str_field(value, "webhook_id")?,
        }),
        "subthread" => Ok(Provenance::Subthread {
            thread_id: parse_thread_field(value, "thread_id")?,
        }),
        "system" => Ok(Provenance::System),
        "plugin" => {
            let plugin_id = str_field(value, "plugin_id")?.to_owned();
            PluginId::new(plugin_id.clone())
                .map_err(|error| StorageError::InvalidEvent(error.to_string()))?;
            Ok(Provenance::Plugin { plugin_id })
        }
        other => Err(StorageError::InvalidEvent(format!(
            "invalid provenance kind {other:?}"
        ))),
    }
}

pub(crate) fn encode_content_block(block: &ContentBlock) -> JsonValue {
    match block {
        ContentBlock::Text { text, provenance } => object(vec![
            ("type", s("text")),
            ("text", s(text)),
            ("provenance", encode_provenance(provenance)),
        ]),
        ContentBlock::ToolCall {
            call_id,
            name,
            input,
            provenance,
        } => object(vec![
            ("type", s("tool_call")),
            ("call_id", id_value(call_id.as_str())),
            ("name", s(name)),
            ("input", input.clone()),
            ("provenance", encode_provenance(provenance)),
        ]),
        ContentBlock::ToolResult {
            call_id,
            content,
            is_error,
            provenance,
        } => object(vec![
            ("type", s("tool_result")),
            ("call_id", id_value(call_id.as_str())),
            ("content", s(content)),
            ("is_error", JsonValue::Bool(*is_error)),
            ("provenance", encode_provenance(provenance)),
        ]),
        ContentBlock::Special(block) => {
            let JsonValue::Object(mut map) = block.to_json_value() else {
                unreachable!("special block encodes as object");
            };
            map.insert("type".to_owned(), s("special"));
            JsonValue::Object(map)
        }
    }
}

fn decode_content_block(value: &JsonValue) -> Result<ContentBlock, StorageError> {
    match str_field(value, "type")?.as_str() {
        "text" => Ok(ContentBlock::Text {
            text: str_field(value, "text")?,
            provenance: decode_provenance(field(value, "provenance")?)?,
        }),
        "tool_call" => Ok(ContentBlock::ToolCall {
            call_id: parse_call_id(field(value, "call_id")?, "call_id")?,
            name: str_field(value, "name")?,
            input: field(value, "input")?.clone(),
            provenance: decode_provenance(field(value, "provenance")?)?,
        }),
        "tool_result" => Ok(ContentBlock::ToolResult {
            call_id: parse_call_id(field(value, "call_id")?, "call_id")?,
            content: str_field(value, "content")?,
            is_error: bool_field(value, "is_error")?,
            provenance: decode_provenance(field(value, "provenance")?)?,
        }),
        "special" => {
            let JsonValue::Object(mut map) = value.clone() else {
                unreachable!("content block is object");
            };
            map.remove("type");
            let block =
                SpecialBlock::from_json_value(&JsonValue::Object(map)).map_err(|error| {
                    StorageError::InvalidEvent(format!("invalid special block: {error}"))
                })?;
            Ok(ContentBlock::Special(block))
        }
        other => Err(StorageError::InvalidEvent(format!(
            "invalid content block type {other:?}"
        ))),
    }
}

pub(crate) fn encode_content_blocks(blocks: &[ContentBlock]) -> JsonValue {
    JsonValue::Array(blocks.iter().map(encode_content_block).collect())
}

fn decode_content_blocks(values: &[JsonValue]) -> Result<Vec<ContentBlock>, StorageError> {
    values.iter().map(decode_content_block).collect()
}

/// Encode a domain `Message` to JSON value.
pub(crate) fn encode_message(message: &Message) -> JsonValue {
    object(vec![
        ("id", id_value(message.id.as_str())),
        ("thread_id", id_value(message.thread_id.as_str())),
        ("source", encode_message_source(&message.source)),
        (
            "item_type",
            match message.item_type {
                Some(item_type) => s(item_type_str(item_type)),
                None => JsonValue::Null,
            },
        ),
        ("content", encode_content_blocks(&message.content)),
        ("wake", JsonValue::Bool(message.wake)),
        ("dedup_key", s(&message.dedup_key)),
        (
            "metadata",
            message.metadata.clone().unwrap_or(JsonValue::Null),
        ),
        (
            "created_at",
            JsonValue::Unsigned(message.created_at.as_unix_millis()),
        ),
    ])
}

/// Decode a domain `Message` from JSON value.
pub(crate) fn decode_message(value: &JsonValue) -> Result<Message, StorageError> {
    let message = Message {
        id: parse_message_id(field(value, "id")?, "id")?,
        thread_id: parse_thread_field(value, "thread_id")?,
        source: decode_message_source(field(value, "source")?)?,
        item_type: match opt_field(value, "item_type")? {
            Some(field) => Some(parse_item_type(field, "item_type")?),
            None => None,
        },
        content: decode_content_blocks(array_field(value, "content")?)?,
        wake: bool_field(value, "wake")?,
        dedup_key: str_field(value, "dedup_key")?,
        metadata: opt_field(value, "metadata")?.cloned(),
        created_at: timestamp_field(value, "created_at")?,
    };
    validate_special_message(&message).map_err(|error| {
        StorageError::InvalidEvent(format!("invalid special block message: {error}"))
    })?;
    Ok(message)
}

/// Encode an `InboxItem` to JSON value.
pub(crate) fn encode_inbox_item(item: &InboxItem) -> JsonValue {
    object(vec![
        ("id", id_value(item.id.as_str())),
        ("type", s(item_type_str(item.item_type))),
        ("delivery", s(delivery_str(item.delivery))),
        ("wake", JsonValue::Bool(item.wake)),
        ("source", encode_message_source(&item.source)),
        ("content", encode_content_blocks(&item.content)),
        ("dedup_key", s(&item.dedup_key)),
        ("metadata", item.metadata.clone().unwrap_or(JsonValue::Null)),
        (
            "created_at",
            JsonValue::Unsigned(item.created_at.as_unix_millis()),
        ),
    ])
}

/// Decode an `InboxItem` from JSON value.
pub(crate) fn decode_inbox_item(value: &JsonValue) -> Result<InboxItem, StorageError> {
    let item = InboxItem {
        id: parse_message_id(field(value, "id")?, "id")?,
        item_type: parse_item_type(field(value, "type")?, "type")?,
        delivery: parse_delivery(field(value, "delivery")?, "delivery")?,
        wake: bool_field(value, "wake")?,
        source: decode_message_source(field(value, "source")?)?,
        content: decode_content_blocks(array_field(value, "content")?)?,
        dedup_key: str_field(value, "dedup_key")?,
        metadata: opt_field(value, "metadata")?.cloned(),
        created_at: timestamp_field(value, "created_at")?,
    };
    validate_special_inbox_item(&item).map_err(|error| {
        StorageError::InvalidEvent(format!("invalid special block inbox item: {error}"))
    })?;
    Ok(item)
}

/// Encode a `TerminalErrorRef` to JSON value.
pub(crate) fn encode_error_ref(error: &TerminalErrorRef) -> JsonValue {
    object(vec![
        ("agos_code", opt_s(&error.agos_code)),
        ("message", s(&error.message)),
        ("retryable", JsonValue::Bool(error.retryable)),
    ])
}

/// Decode a `TerminalErrorRef` from JSON value.
pub(crate) fn decode_error_ref(value: &JsonValue) -> Result<TerminalErrorRef, StorageError> {
    Ok(TerminalErrorRef {
        agos_code: opt_str_field(value, "agos_code")?,
        message: str_field(value, "message")?,
        retryable: opt_bool_field(value, "retryable")?.unwrap_or(false),
    })
}

/// Encode a `JsonValue` payload field as an opaque JSON string.
pub(crate) fn encode_optional_json(value: &Option<JsonValue>) -> JsonValue {
    value.clone().unwrap_or(JsonValue::Null)
}

/// Decode an optional opaque JSON field.
fn decode_optional_json(value: &JsonValue, name: &str) -> Result<Option<JsonValue>, StorageError> {
    Ok(opt_field(value, name)?.cloned())
}

/// Encode a required opaque JSON field.
fn encode_required_json(value: &JsonValue) -> JsonValue {
    value.clone()
}

fn encode_finish_reason(reason: FinishReason) -> JsonValue {
    s(reason.as_str())
}

fn decode_finish_reason(value: &JsonValue, name: &str) -> Result<FinishReason, StorageError> {
    let raw = as_str(value, name)?;
    raw.parse::<FinishReason>()
        .map_err(|error| StorageError::InvalidEvent(error.to_string()))
}

/// Encode a `JobType` wire string.
pub(crate) fn job_type_str(job_type: JobType) -> &'static str {
    match job_type {
        JobType::Shell => "shell",
        JobType::Subagent => "subagent",
    }
}

/// Encode a `JobStatus` wire string.
pub(crate) fn job_status_str(status: JobStatus) -> &'static str {
    match status {
        JobStatus::Running => "running",
        JobStatus::Completed => "completed",
        JobStatus::Error => "error",
        JobStatus::Cancelled => "cancelled",
    }
}

fn parse_job_type(value: &JsonValue, name: &str) -> Result<JobType, StorageError> {
    match as_str(value, name)? {
        "shell" => Ok(JobType::Shell),
        "subagent" => Ok(JobType::Subagent),
        other => Err(StorageError::InvalidEvent(format!(
            "invalid {name} {other:?}"
        ))),
    }
}

/// Parse a `JobStatus` wire string.
pub(crate) fn parse_job_status_str(raw: &str) -> Result<JobStatus, StorageError> {
    match raw {
        "running" => Ok(JobStatus::Running),
        "completed" => Ok(JobStatus::Completed),
        "error" => Ok(JobStatus::Error),
        "cancelled" => Ok(JobStatus::Cancelled),
        other => Err(StorageError::InvalidEvent(format!(
            "invalid job status {other:?}"
        ))),
    }
}

fn parse_job_status(value: &JsonValue, name: &str) -> Result<JobStatus, StorageError> {
    parse_job_status_str(as_str(value, name)?)
}

fn encode_job_snapshot(snapshot: &JobSnapshot) -> JsonValue {
    object(vec![
        ("job_id", id_value(snapshot.job_id.as_str())),
        ("call_id", id_value(snapshot.call_id.as_str())),
        ("tool_name", s(&snapshot.tool_name)),
        ("job_type", s(job_type_str(snapshot.job_type))),
        ("status", s(job_status_str(snapshot.status))),
        ("child_thread_id", opt_id(&snapshot.child_thread_id)),
    ])
}

fn decode_job_snapshot(value: &JsonValue) -> Result<JobSnapshot, StorageError> {
    Ok(JobSnapshot {
        job_id: parse_call_id(field(value, "job_id")?, "job_id")?,
        call_id: parse_call_id(field(value, "call_id")?, "call_id")?,
        tool_name: str_field(value, "tool_name")?,
        job_type: parse_job_type(field(value, "job_type")?, "job_type")?,
        status: parse_job_status(field(value, "status")?, "status")?,
        child_thread_id: parse_opt_thread_field(value, "child_thread_id")?,
    })
}

fn encode_message_ids(ids: &[MessageId]) -> JsonValue {
    JsonValue::Array(ids.iter().map(|id| s(id.as_str())).collect())
}

fn decode_message_ids(values: &[JsonValue]) -> Result<Vec<MessageId>, StorageError> {
    values
        .iter()
        .map(|value| parse_message_id(value, "message_id"))
        .collect()
}

fn encode_call_ids(ids: &[ToolCallId]) -> JsonValue {
    JsonValue::Array(ids.iter().map(|id| s(id.as_str())).collect())
}

fn decode_call_ids(values: &[JsonValue]) -> Result<Vec<ToolCallId>, StorageError> {
    values
        .iter()
        .map(|value| parse_call_id(value, "call_id"))
        .collect()
}

fn encode_turn_ids(ids: &[TurnId]) -> JsonValue {
    JsonValue::Array(ids.iter().map(|id| s(id.as_str())).collect())
}

fn decode_turn_ids(values: &[JsonValue]) -> Result<Vec<TurnId>, StorageError> {
    values
        .iter()
        .map(|value| parse_turn_id(value, "turn_id"))
        .collect()
}

/// Encode the payload body object of an [`EventPayload`].
pub(crate) fn encode_payload(payload: &EventPayload) -> JsonValue {
    match payload {
        EventPayload::BotCreated(payload) => object(vec![
            ("name", opt_s(&payload.name)),
            ("priority", JsonValue::Unsigned(u64::from(payload.priority))),
            (
                "plugins",
                JsonValue::Array(
                    payload
                        .plugins
                        .iter()
                        .map(encode_plugin_registration)
                        .collect(),
                ),
            ),
        ]),
        EventPayload::BotDeleted(payload) => object(vec![("reason", opt_s(&payload.reason))]),
        EventPayload::BotPluginRegistered(payload) => object(vec![
            ("plugin_id", s(payload.plugin_id.as_str())),
            ("version", encode_plugin_version(&payload.version)),
            ("config", payload.config.clone()),
        ]),
        EventPayload::BotPluginUnregistered(payload) => {
            object(vec![("plugin_id", s(payload.plugin_id.as_str()))])
        }
        EventPayload::ThreadCreated(payload) => object(vec![
            ("title", opt_s(&payload.title)),
            ("parent_thread_id", opt_id(&payload.parent_thread_id)),
            ("priority", JsonValue::Unsigned(u64::from(payload.priority))),
            ("origin", s(payload.origin.as_str())),
            ("created_by_plugin", opt_id(&payload.created_by_plugin)),
        ]),
        EventPayload::ThreadForked(payload) => object(vec![
            (
                "source_thread_id",
                id_value(payload.source_thread_id.as_str()),
            ),
            (
                "prefix_head_segment_id",
                opt_id(&payload.prefix_head_segment_id),
            ),
            (
                "referenced_active_jobs",
                JsonValue::Array(
                    payload
                        .referenced_active_jobs
                        .iter()
                        .map(encode_job_snapshot)
                        .collect(),
                ),
            ),
        ]),
        EventPayload::ThreadHookExecuted(payload) => encode_core_hook_execution(payload),
        EventPayload::ThreadCoreStateUpdated(payload) => {
            object(vec![("state", encode_core_thread_state(&payload.state))])
        }
        EventPayload::ThreadTerminated(payload) => object(vec![
            ("reason", opt_s(&payload.reason)),
            (
                "cancelled_open_turns",
                encode_turn_ids(&payload.cancelled_open_turns),
            ),
        ]),
        EventPayload::ThreadDeleted(payload) => object(vec![("reason", opt_s(&payload.reason))]),
        EventPayload::InboxEnqueued(payload) => {
            object(vec![("item", encode_inbox_item(&payload.item))])
        }
        EventPayload::InboxDelivered(payload) => object(vec![
            ("inbox_id", id_value(payload.inbox_id.as_str())),
            ("item_type", s(item_type_str(payload.item_type))),
            ("message", encode_message(&payload.message)),
        ]),
        EventPayload::InboxCancelled(payload) => object(vec![
            ("inbox_id", id_value(payload.inbox_id.as_str())),
            (
                "reason",
                s(match payload.reason {
                    InboxCancelReason::User => "user",
                    InboxCancelReason::WaitConsumed => "wait_consumed",
                }),
            ),
        ]),
        EventPayload::InboxDeliveryChanged(payload) => object(vec![
            ("inbox_id", id_value(payload.inbox_id.as_str())),
            ("delivery", s(delivery_str(payload.delivery))),
        ]),
        EventPayload::ModelRequested(payload) => object(vec![
            ("turn_id", id_value(payload.turn_id.as_str())),
            (
                "trigger_message_id",
                id_value(payload.trigger_message_id.as_str()),
            ),
            (
                "reply_message_id",
                id_value(payload.reply_message_id.as_str()),
            ),
            ("message_ids", encode_message_ids(&payload.message_ids)),
        ]),
        EventPayload::ModelResponded(payload) => object(vec![
            ("turn_id", id_value(payload.turn_id.as_str())),
            (
                "reply_message_id",
                id_value(payload.reply_message_id.as_str()),
            ),
            ("content", encode_content_blocks(&payload.content)),
            ("finish_reason", encode_finish_reason(payload.finish_reason)),
            ("usage", encode_optional_json(&payload.usage)),
        ]),
        EventPayload::ModelFailed(payload) => object(vec![
            ("turn_id", id_value(payload.turn_id.as_str())),
            (
                "trigger_message_id",
                id_value(payload.trigger_message_id.as_str()),
            ),
            (
                "reply_message_id",
                id_value(payload.reply_message_id.as_str()),
            ),
            ("error", encode_error_ref(&payload.error)),
        ]),
        EventPayload::MessageAppended(message) => encode_message(message),
        EventPayload::StepCheckpointed(payload) => object(vec![
            ("turn_id", id_value(payload.turn_id.as_str())),
            (
                "reply_message_id",
                id_value(payload.reply_message_id.as_str()),
            ),
            (
                "consumed_message_ids",
                encode_message_ids(&payload.consumed_message_ids),
            ),
        ]),
        EventPayload::ExecutionInterrupted(payload) => object(vec![("reason", s(&payload.reason))]),
        EventPayload::TurnResumed(payload) => object(vec![
            (
                "trigger_message_id",
                id_value(payload.trigger_message_id.as_str()),
            ),
            ("attempt", JsonValue::Unsigned(u64::from(payload.attempt))),
        ]),
        EventPayload::ToolCallStarted(payload) => object(vec![
            ("call_id", id_value(payload.call_id.as_str())),
            ("turn_id", id_value(payload.turn_id.as_str())),
            (
                "reply_message_id",
                id_value(payload.reply_message_id.as_str()),
            ),
            ("provider_call_id", opt_s(&payload.provider_call_id)),
            ("tool_name", s(&payload.tool_name)),
            ("input", encode_required_json(&payload.input)),
            ("idempotency_key", s(&payload.idempotency_key)),
            ("attempt", JsonValue::Unsigned(u64::from(payload.attempt))),
        ]),
        EventPayload::ToolCallCompleted(payload) => object(vec![
            ("call_id", id_value(payload.call_id.as_str())),
            (
                "status",
                s(match payload.status {
                    ToolCompletedStatus::Ok => "ok",
                    ToolCompletedStatus::Error => "error",
                }),
            ),
            ("result", encode_optional_json(&payload.result)),
            (
                "error",
                payload
                    .error
                    .as_ref()
                    .map(encode_error_ref)
                    .unwrap_or(JsonValue::Null),
            ),
            ("duration_ms", JsonValue::Unsigned(payload.duration_ms)),
        ]),
        EventPayload::ToolCallFailed(payload) => object(vec![
            ("call_id", id_value(payload.call_id.as_str())),
            ("error", encode_error_ref(&payload.error)),
        ]),
        EventPayload::JobStarted(payload) => object(vec![
            ("job_id", id_value(payload.job_id.as_str())),
            ("call_id", id_value(payload.call_id.as_str())),
            ("turn_id", id_value(payload.turn_id.as_str())),
            (
                "reply_message_id",
                id_value(payload.reply_message_id.as_str()),
            ),
            ("tool_name", s(&payload.tool_name)),
            ("job_type", s(job_type_str(payload.job_type))),
            ("input", encode_required_json(&payload.input)),
            ("background", JsonValue::Bool(payload.background)),
            ("notification_id", opt_id(&payload.notification_id)),
            ("child_thread_id", opt_id(&payload.child_thread_id)),
        ]),
        EventPayload::JobBackgrounded(payload) => object(vec![
            ("job_id", id_value(payload.job_id.as_str())),
            (
                "notification_id",
                id_value(payload.notification_id.as_str()),
            ),
        ]),
        EventPayload::JobCompleted(payload) => object(vec![
            ("job_id", id_value(payload.job_id.as_str())),
            ("status", s(job_status_str(payload.status))),
            ("result", encode_optional_json(&payload.result)),
            ("output", opt_s(&payload.output)),
            (
                "error",
                payload
                    .error
                    .as_ref()
                    .map(encode_error_ref)
                    .unwrap_or(JsonValue::Null),
            ),
            (
                "timeout",
                match payload.timeout {
                    Some(value) => JsonValue::Bool(value),
                    None => JsonValue::Null,
                },
            ),
            (
                "notification_suppressed_by_wait",
                match payload.notification_suppressed_by_wait {
                    Some(value) => JsonValue::Bool(value),
                    None => JsonValue::Null,
                },
            ),
        ]),
        EventPayload::JobWaitConsumed(payload) => object(vec![
            ("job_id", id_value(payload.job_id.as_str())),
            ("wait_call_ids", encode_call_ids(&payload.wait_call_ids)),
            ("notification_id", opt_id(&payload.notification_id)),
        ]),
        EventPayload::TurnStarted(payload) => object(vec![
            ("turn_id", id_value(payload.turn_id.as_str())),
            (
                "trigger_message_id",
                id_value(payload.trigger_message_id.as_str()),
            ),
            (
                "reply_message_id",
                id_value(payload.reply_message_id.as_str()),
            ),
        ]),
        EventPayload::TurnBlockStarted(payload) => object(vec![
            ("turn_id", id_value(payload.turn_id.as_str())),
            (
                "reply_message_id",
                id_value(payload.reply_message_id.as_str()),
            ),
            (
                "block_index",
                JsonValue::Unsigned(u64::from(payload.block_index)),
            ),
            ("block_type", s(&payload.block_type)),
        ]),
        EventPayload::TurnTextDelta(payload) => object(vec![
            ("turn_id", id_value(payload.turn_id.as_str())),
            (
                "reply_message_id",
                id_value(payload.reply_message_id.as_str()),
            ),
            (
                "block_index",
                JsonValue::Unsigned(u64::from(payload.block_index)),
            ),
            ("delta", s(&payload.delta)),
        ]),
        EventPayload::TurnCompleted(payload) => object(vec![
            ("turn_id", id_value(payload.turn_id.as_str())),
            (
                "reply_message_id",
                id_value(payload.reply_message_id.as_str()),
            ),
            ("message", encode_message(&payload.message)),
            ("finish_reason", encode_finish_reason(payload.finish_reason)),
            ("usage", encode_optional_json(&payload.usage)),
        ]),
        EventPayload::TurnFailed(payload) => object(vec![
            ("turn_id", id_value(payload.turn_id.as_str())),
            ("error", encode_error_ref(&payload.error)),
        ]),
        EventPayload::ToolProgress(payload) => object(vec![
            ("call_id", id_value(payload.call_id.as_str())),
            ("message", s(&payload.message)),
            ("data", encode_optional_json(&payload.data)),
        ]),
    }
}

/// Decode a payload body for a specific durable or volatile event kind.
pub(crate) fn decode_payload(
    kind: EventKind,
    value: &JsonValue,
) -> Result<EventPayload, StorageError> {
    let payload = match kind {
        EventKind::BotCreated => {
            let plugins = match opt_array_field(value, "plugins")? {
                [] => Vec::new(),
                items => items
                    .iter()
                    .map(decode_plugin_registration)
                    .collect::<Result<Vec<_>, _>>()?,
            };
            let payload = BotCreatedPayload {
                name: opt_str_field(value, "name")?,
                priority: u8_field(value, "priority")?,
                plugins,
            };
            payload.validate().map_err(StorageError::InvalidEvent)?;
            EventPayload::BotCreated(payload)
        }
        EventKind::BotDeleted => EventPayload::BotDeleted(BotDeletedPayload {
            reason: opt_str_field(value, "reason")?,
        }),
        EventKind::BotPluginRegistered => {
            ensure_object_fields(
                value,
                &["plugin_id", "version", "config"],
                "bot.plugin_registered",
            )?;
            let payload = BotPluginRegisteredPayload {
                plugin_id: PluginId::new(str_field(value, "plugin_id")?)
                    .map_err(|error| StorageError::InvalidEvent(error.to_string()))?,
                version: decode_plugin_version(field(value, "version")?)?,
                config: field(value, "config")?.clone(),
            };
            payload.validate().map_err(StorageError::InvalidEvent)?;
            EventPayload::BotPluginRegistered(payload)
        }
        EventKind::BotPluginUnregistered => {
            ensure_object_fields(value, &["plugin_id"], "bot.plugin_unregistered")?;
            EventPayload::BotPluginUnregistered(BotPluginUnregisteredPayload {
                plugin_id: PluginId::new(str_field(value, "plugin_id")?)
                    .map_err(|error| StorageError::InvalidEvent(error.to_string()))?,
            })
        }
        EventKind::ThreadCreated => {
            let created_by_plugin = match opt_field(value, "created_by_plugin")? {
                None => None,
                Some(JsonValue::String(plugin_id)) => Some(
                    PluginId::new(plugin_id.clone())
                        .map_err(|error| StorageError::InvalidEvent(error.to_string()))?,
                ),
                Some(other) => {
                    return Err(StorageError::InvalidEvent(format!(
                        "thread.created created_by_plugin must be a string or null, got {other:?}"
                    )));
                }
            };
            EventPayload::ThreadCreated(ThreadCreatedPayload {
                title: opt_str_field(value, "title")?,
                parent_thread_id: parse_opt_thread_field(value, "parent_thread_id")?,
                priority: u8_field(value, "priority")?,
                origin: parse_thread_origin(field(value, "origin")?)?,
                created_by_plugin,
            })
        }
        EventKind::ThreadForked => EventPayload::ThreadForked(ThreadForkedPayload {
            source_thread_id: parse_thread_field(value, "source_thread_id")?,
            prefix_head_segment_id: parse_opt_segment_field(value, "prefix_head_segment_id")?,
            referenced_active_jobs: opt_array_field(value, "referenced_active_jobs")?
                .iter()
                .map(decode_job_snapshot)
                .collect::<Result<Vec<_>, _>>()?,
        }),
        EventKind::ThreadHookExecuted => {
            EventPayload::ThreadHookExecuted(decode_core_hook_execution(value)?)
        }
        EventKind::ThreadCoreStateUpdated => {
            ensure_object_fields(value, &["state"], "thread.core_state_updated")?;
            let state = decode_core_thread_state(field(value, "state")?)?;
            EventPayload::ThreadCoreStateUpdated(
                ThreadCoreStateUpdatedPayload::new(state).map_err(StorageError::InvalidEvent)?,
            )
        }
        EventKind::ThreadTerminated => EventPayload::ThreadTerminated(ThreadTerminatedPayload {
            reason: opt_str_field(value, "reason")?,
            cancelled_open_turns: decode_turn_ids(opt_array_field(value, "cancelled_open_turns")?)?,
        }),
        EventKind::ThreadDeleted => EventPayload::ThreadDeleted(ThreadDeletedPayload {
            reason: opt_str_field(value, "reason")?,
        }),
        EventKind::InboxEnqueued => EventPayload::InboxEnqueued(InboxEnqueuedPayload {
            item: decode_inbox_item(field(value, "item")?)?,
        }),
        EventKind::InboxDelivered => EventPayload::InboxDelivered(InboxDeliveredPayload {
            inbox_id: parse_message_id(field(value, "inbox_id")?, "inbox_id")?,
            item_type: parse_item_type(field(value, "item_type")?, "item_type")?,
            message: decode_message(field(value, "message")?)?,
        }),
        EventKind::InboxCancelled => EventPayload::InboxCancelled(InboxCancelledPayload {
            inbox_id: parse_message_id(field(value, "inbox_id")?, "inbox_id")?,
            reason: match str_field(value, "reason")?.as_str() {
                "user" => InboxCancelReason::User,
                "wait_consumed" => InboxCancelReason::WaitConsumed,
                other => {
                    return Err(StorageError::InvalidEvent(format!(
                        "invalid inbox cancel reason {other:?}"
                    )));
                }
            },
        }),
        EventKind::InboxDeliveryChanged => {
            EventPayload::InboxDeliveryChanged(InboxDeliveryChangedPayload {
                inbox_id: parse_message_id(field(value, "inbox_id")?, "inbox_id")?,
                delivery: parse_delivery(field(value, "delivery")?, "delivery")?,
            })
        }
        EventKind::ModelRequested => EventPayload::ModelRequested(ModelRequestedPayload {
            turn_id: parse_turn_id(field(value, "turn_id")?, "turn_id")?,
            trigger_message_id: parse_message_id(
                field(value, "trigger_message_id")?,
                "trigger_message_id",
            )?,
            reply_message_id: parse_message_id(
                field(value, "reply_message_id")?,
                "reply_message_id",
            )?,
            message_ids: decode_message_ids(opt_array_field(value, "message_ids")?)?,
        }),
        EventKind::ModelResponded => EventPayload::ModelResponded(ModelRespondedPayload {
            turn_id: parse_turn_id(field(value, "turn_id")?, "turn_id")?,
            reply_message_id: parse_message_id(
                field(value, "reply_message_id")?,
                "reply_message_id",
            )?,
            content: decode_content_blocks(array_field(value, "content")?)?,
            finish_reason: decode_finish_reason(field(value, "finish_reason")?, "finish_reason")?,
            usage: decode_optional_json(value, "usage")?,
        }),
        EventKind::ModelFailed => EventPayload::ModelFailed(ModelFailedPayload {
            turn_id: parse_turn_id(field(value, "turn_id")?, "turn_id")?,
            trigger_message_id: parse_message_id(
                field(value, "trigger_message_id")?,
                "trigger_message_id",
            )?,
            reply_message_id: parse_message_id(
                field(value, "reply_message_id")?,
                "reply_message_id",
            )?,
            error: decode_error_ref(field(value, "error")?)?,
        }),
        EventKind::MessageAppended => EventPayload::MessageAppended(decode_message(value)?),
        EventKind::StepCheckpointed => EventPayload::StepCheckpointed(StepCheckpointedPayload {
            turn_id: parse_turn_id(field(value, "turn_id")?, "turn_id")?,
            reply_message_id: parse_message_id(
                field(value, "reply_message_id")?,
                "reply_message_id",
            )?,
            consumed_message_ids: decode_message_ids(opt_array_field(
                value,
                "consumed_message_ids",
            )?)?,
        }),
        EventKind::ExecutionInterrupted => {
            EventPayload::ExecutionInterrupted(ExecutionInterruptedPayload {
                reason: str_field(value, "reason")?,
            })
        }
        EventKind::TurnResumed => EventPayload::TurnResumed(TurnResumedPayload {
            trigger_message_id: parse_message_id(
                field(value, "trigger_message_id")?,
                "trigger_message_id",
            )?,
            attempt: u32_field(value, "attempt")?,
        }),
        EventKind::ToolCallStarted => EventPayload::ToolCallStarted(ToolCallStartedPayload {
            call_id: parse_call_id(field(value, "call_id")?, "call_id")?,
            turn_id: parse_turn_id(field(value, "turn_id")?, "turn_id")?,
            reply_message_id: parse_message_id(
                field(value, "reply_message_id")?,
                "reply_message_id",
            )?,
            provider_call_id: opt_str_field(value, "provider_call_id")?,
            tool_name: str_field(value, "tool_name")?,
            input: field(value, "input")?.clone(),
            idempotency_key: str_field(value, "idempotency_key")?,
            attempt: u32_field(value, "attempt")?,
        }),
        EventKind::ToolCallCompleted => EventPayload::ToolCallCompleted(ToolCallCompletedPayload {
            call_id: parse_call_id(field(value, "call_id")?, "call_id")?,
            status: match str_field(value, "status")?.as_str() {
                "ok" => ToolCompletedStatus::Ok,
                "error" => ToolCompletedStatus::Error,
                other => {
                    return Err(StorageError::InvalidEvent(format!(
                        "invalid tool completed status {other:?}"
                    )));
                }
            },
            result: decode_optional_json(value, "result")?,
            error: match opt_field(value, "error")? {
                Some(field) => Some(decode_error_ref(field)?),
                None => None,
            },
            duration_ms: u64_field(value, "duration_ms")?,
        }),
        EventKind::ToolCallFailed => EventPayload::ToolCallFailed(ToolCallFailedPayload {
            call_id: parse_call_id(field(value, "call_id")?, "call_id")?,
            error: decode_error_ref(field(value, "error")?)?,
        }),
        EventKind::JobStarted => EventPayload::JobStarted(JobStartedPayload {
            job_id: parse_call_id(field(value, "job_id")?, "job_id")?,
            call_id: parse_call_id(field(value, "call_id")?, "call_id")?,
            turn_id: parse_turn_id(field(value, "turn_id")?, "turn_id")?,
            reply_message_id: parse_message_id(
                field(value, "reply_message_id")?,
                "reply_message_id",
            )?,
            tool_name: str_field(value, "tool_name")?,
            job_type: parse_job_type(field(value, "job_type")?, "job_type")?,
            input: field(value, "input")?.clone(),
            background: bool_field(value, "background")?,
            notification_id: parse_opt_message_field(value, "notification_id")?,
            child_thread_id: parse_opt_thread_field(value, "child_thread_id")?,
        }),
        EventKind::JobBackgrounded => EventPayload::JobBackgrounded(JobBackgroundedPayload {
            job_id: parse_call_id(field(value, "job_id")?, "job_id")?,
            notification_id: parse_message_id(field(value, "notification_id")?, "notification_id")?,
        }),
        EventKind::JobCompleted => EventPayload::JobCompleted(JobCompletedPayload {
            job_id: parse_call_id(field(value, "job_id")?, "job_id")?,
            status: parse_job_status(field(value, "status")?, "status")?,
            result: decode_optional_json(value, "result")?,
            output: opt_str_field(value, "output")?,
            error: match opt_field(value, "error")? {
                Some(field) => Some(decode_error_ref(field)?),
                None => None,
            },
            timeout: opt_bool_field(value, "timeout")?,
            notification_suppressed_by_wait: opt_bool_field(
                value,
                "notification_suppressed_by_wait",
            )?,
        }),
        EventKind::JobWaitConsumed => EventPayload::JobWaitConsumed(JobWaitConsumedPayload {
            job_id: parse_call_id(field(value, "job_id")?, "job_id")?,
            wait_call_ids: decode_call_ids(opt_array_field(value, "wait_call_ids")?)?,
            notification_id: parse_opt_message_field(value, "notification_id")?,
        }),
        EventKind::TurnStarted => EventPayload::TurnStarted(TurnStartedPayload {
            turn_id: parse_turn_id(field(value, "turn_id")?, "turn_id")?,
            trigger_message_id: parse_message_id(
                field(value, "trigger_message_id")?,
                "trigger_message_id",
            )?,
            reply_message_id: parse_message_id(
                field(value, "reply_message_id")?,
                "reply_message_id",
            )?,
        }),
        EventKind::TurnBlockStarted => EventPayload::TurnBlockStarted(TurnBlockStartedPayload {
            turn_id: parse_turn_id(field(value, "turn_id")?, "turn_id")?,
            reply_message_id: parse_message_id(
                field(value, "reply_message_id")?,
                "reply_message_id",
            )?,
            block_index: u32_field(value, "block_index")?,
            block_type: str_field(value, "block_type")?,
        }),
        EventKind::TurnTextDelta => EventPayload::TurnTextDelta(TurnTextDeltaPayload {
            turn_id: parse_turn_id(field(value, "turn_id")?, "turn_id")?,
            reply_message_id: parse_message_id(
                field(value, "reply_message_id")?,
                "reply_message_id",
            )?,
            block_index: u32_field(value, "block_index")?,
            delta: str_field(value, "delta")?,
        }),
        EventKind::TurnCompleted => EventPayload::TurnCompleted(TurnCompletedPayload {
            turn_id: parse_turn_id(field(value, "turn_id")?, "turn_id")?,
            reply_message_id: parse_message_id(
                field(value, "reply_message_id")?,
                "reply_message_id",
            )?,
            message: decode_message(field(value, "message")?)?,
            finish_reason: decode_finish_reason(field(value, "finish_reason")?, "finish_reason")?,
            usage: decode_optional_json(value, "usage")?,
        }),
        EventKind::TurnFailed => EventPayload::TurnFailed(TurnFailedPayload {
            turn_id: parse_turn_id(field(value, "turn_id")?, "turn_id")?,
            error: decode_error_ref(field(value, "error")?)?,
        }),
        EventKind::ToolProgress => EventPayload::ToolProgress(ToolProgressPayload {
            call_id: parse_call_id(field(value, "call_id")?, "call_id")?,
            message: str_field(value, "message")?,
            data: decode_optional_json(value, "data")?,
        }),
    };
    Ok(payload)
}

/// Encode a payload body to stored JSON text.
pub(crate) fn encode_payload_text(payload: &EventPayload) -> Result<String, StorageError> {
    json::to_string(&encode_payload(payload))
}

/// Decode a stored payload body from JSON text.
pub(crate) fn decode_payload_text(
    kind: EventKind,
    text: &str,
) -> Result<EventPayload, StorageError> {
    let value = json::parse(text)?;
    decode_payload(kind, &value)
}
