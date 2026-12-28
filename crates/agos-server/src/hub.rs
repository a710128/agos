//! Thread event hub: atomic subscribe/replay registration and live dispatch.
//!
//! Spec: docs/architecture/protocol.md, docs/architecture/persistence.md

use crate::errors::{internal_error, map_storage_error};
use crate::id::SystemIdGenerator;
use agos_domain::{FinishReason, IdGenerator, Message, MessageId, ThreadId, TurnId};
use agos_kernel::{Kernel, ThreadTurnEvent, TurnBlockType, TurnEvent, TurnEventListener};
use agos_protocol::{
    BlockTypeDto, ContentBlockDto, JsonRpcResponse, RequestId, RpcError, ThreadEventDto,
    ThreadEventParams, ThreadReplayCompleteParams, ThreadSubscribeResult, TurnFailedErrorDto,
    encode_line,
};
use agos_storage::{EventKind, EventQuery};
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::mpsc::Sender;
use std::sync::{Mutex, MutexGuard, PoisonError};

type WriterSender = Sender<Vec<u8>>;

struct SubscriptionEntry {
    thread_id: ThreadId,
    connection_id: u64,
    sender: WriterSender,
    cursor: u64,
}

#[derive(Default)]
struct HubState {
    subscriptions: HashMap<String, SubscriptionEntry>,
}

/// Shared event hub coordinating atomic subscription registration with the
/// kernel turn event listener.
pub struct EventHub {
    state: Mutex<HubState>,
    ids: Mutex<SystemIdGenerator>,
}

impl Default for EventHub {
    fn default() -> Self {
        Self::new()
    }
}

impl EventHub {
    /// Construct an empty event hub.
    pub fn new() -> Self {
        Self {
            state: Mutex::new(HubState::default()),
            ids: Mutex::new(SystemIdGenerator::new()),
        }
    }

    /// Atomically capture the cursor, build replay, queue the subscribe
    /// response/replay/replay_complete notifications, and register the
    /// subscription while holding the hub lock.
    #[allow(clippy::too_many_arguments)]
    pub fn subscribe(
        &self,
        kernel: &Kernel,
        connection_id: u64,
        sender: WriterSender,
        request_id: RequestId,
        thread_id: ThreadId,
        after_seq: Option<u64>,
    ) -> Result<(), RpcError> {
        let mut state = lock_state(&self.state);
        let cursor = kernel.storage().last_seq().map_err(map_storage_error)?;
        let replay = match after_seq {
            Some(after_seq) => {
                synthesize_replay(kernel, &thread_id, after_seq, cursor).map_err(|detail| {
                    internal_error(format!("failed to replay thread events: {detail}"))
                })?
            }
            None => Vec::new(),
        };
        let subscription_id = lock_ids(&self.ids).next_subscription_id().to_string();
        let result = ThreadSubscribeResult {
            subscription_id: subscription_id.clone(),
            thread_id: thread_id.to_string(),
            cursor,
        };
        let response = JsonRpcResponse::success_typed(request_id, &result).map_err(|error| {
            internal_error(format!("failed to encode subscribe result: {error}"))
        })?;
        let mut lines = Vec::with_capacity(replay.len() + 2);
        lines.push(
            encode_line(&response)
                .map_err(|error| internal_error(format!("failed to encode response: {error}")))?,
        );
        for (seq, event) in replay {
            let params = ThreadEventParams {
                subscription_id: subscription_id.clone(),
                thread_id: thread_id.to_string(),
                seq,
                event,
            };
            let notification = params.into_notification().map_err(|error| {
                internal_error(format!("failed to encode thread event: {error}"))
            })?;
            lines.push(encode_line(&notification).map_err(|error| {
                internal_error(format!("failed to encode thread event: {error}"))
            })?);
        }
        let complete = ThreadReplayCompleteParams {
            subscription_id: subscription_id.clone(),
            thread_id: thread_id.to_string(),
            cursor,
        }
        .into_notification()
        .map_err(|error| internal_error(format!("failed to encode replay_complete: {error}")))?;
        lines.push(encode_line(&complete).map_err(|error| {
            internal_error(format!("failed to encode replay_complete: {error}"))
        })?);

        for line in lines {
            if sender.send(line).is_err() {
                return Err(internal_error("connection writer is closed"));
            }
        }
        state.subscriptions.insert(
            subscription_id,
            SubscriptionEntry {
                thread_id,
                connection_id,
                sender,
                cursor,
            },
        );
        Ok(())
    }

    /// Cancel a subscription only when it belongs to `connection_id`.
    pub fn unsubscribe(&self, connection_id: u64, subscription_id: &str) -> bool {
        let mut state = lock_state(&self.state);
        match state.subscriptions.get(subscription_id) {
            Some(entry) if entry.connection_id == connection_id => {
                state.subscriptions.remove(subscription_id);
                true
            }
            _ => false,
        }
    }

    /// Remove all subscriptions owned by a disconnected connection.
    pub fn cleanup_connection(&self, connection_id: u64) {
        let mut state = lock_state(&self.state);
        state
            .subscriptions
            .retain(|_, entry| entry.connection_id != connection_id);
    }
}

impl TurnEventListener for EventHub {
    fn on_turn_event(&self, event: &ThreadTurnEvent) {
        let Some(dto) = turn_event_to_dto(&event.event) else {
            return;
        };
        let state = lock_state(&self.state);
        for (subscription_id, entry) in &state.subscriptions {
            if entry.thread_id != event.thread_id || event.event_seq <= entry.cursor {
                continue;
            }
            let params = ThreadEventParams {
                subscription_id: subscription_id.clone(),
                thread_id: entry.thread_id.to_string(),
                seq: event.event_seq,
                event: dto.clone(),
            };
            let Ok(notification) = params.into_notification() else {
                continue;
            };
            let Ok(line) = encode_line(&notification) else {
                continue;
            };
            let _ = entry.sender.send(line);
        }
    }
}

fn lock_state(state: &Mutex<HubState>) -> MutexGuard<'_, HubState> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

fn lock_ids(ids: &Mutex<SystemIdGenerator>) -> MutexGuard<'_, SystemIdGenerator> {
    ids.lock().unwrap_or_else(PoisonError::into_inner)
}

fn turn_event_to_dto(event: &TurnEvent) -> Option<ThreadEventDto> {
    match event {
        TurnEvent::Started {
            turn_id,
            trigger_message_id,
            reply_message_id,
        } => Some(ThreadEventDto::TurnStarted {
            turn_id: turn_id.to_string(),
            trigger_message_id: trigger_message_id.to_string(),
            reply_message_id: reply_message_id.to_string(),
        }),
        TurnEvent::BlockStarted {
            turn_id,
            reply_message_id,
            block_index,
            block_type,
        } => Some(ThreadEventDto::TurnBlockStarted {
            turn_id: turn_id.to_string(),
            reply_message_id: reply_message_id.to_string(),
            block_index: *block_index,
            block_type: block_type_dto(*block_type),
        }),
        TurnEvent::TextDelta {
            turn_id,
            reply_message_id,
            block_index,
            delta,
        } => Some(ThreadEventDto::TurnTextDelta {
            turn_id: turn_id.to_string(),
            reply_message_id: reply_message_id.to_string(),
            block_index: *block_index,
            delta: delta.clone(),
        }),
        TurnEvent::Completed {
            turn_id,
            reply_message_id,
            message,
            finish_reason,
            usage,
        } => Some(ThreadEventDto::TurnCompleted {
            turn_id: turn_id.to_string(),
            reply_message_id: reply_message_id.to_string(),
            message: message.into(),
            finish_reason: *finish_reason,
            usage: usage.clone(),
        }),
        TurnEvent::Failed { turn_id, error } => Some(ThreadEventDto::TurnFailed {
            turn_id: turn_id.to_string(),
            error: TurnFailedErrorDto {
                agos_code: error.agos_code.clone(),
                message: error.message.clone(),
                retryable: error.retryable,
            },
        }),
        _ => None,
    }
}

fn block_type_dto(block_type: TurnBlockType) -> BlockTypeDto {
    match block_type {
        TurnBlockType::Text => BlockTypeDto::Text,
        _ => BlockTypeDto::Other(block_type.as_str().to_owned()),
    }
}

#[derive(Debug, Deserialize)]
struct ModelRequestedPayload {
    turn_id: String,
    trigger_message_id: String,
    reply_message_id: String,
    #[serde(rename = "message_ids")]
    _message_ids: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct ModelFailedPayload {
    turn_id: String,
    trigger_message_id: String,
    reply_message_id: String,
    error: ModelFailedErrorPayload,
}

#[derive(Debug, Deserialize)]
struct ModelFailedErrorPayload {
    agos_code: String,
    message: String,
    retryable: bool,
}

#[derive(Debug, Deserialize)]
struct ModelRespondedPayload {
    turn_id: String,
    reply_message_id: String,
    #[serde(rename = "content")]
    _content: Vec<ContentBlockDto>,
    finish_reason: FinishReason,
    #[serde(default)]
    usage: Option<Value>,
}

fn synthesize_replay(
    kernel: &Kernel,
    thread_id: &ThreadId,
    after_seq: u64,
    cursor: u64,
) -> Result<Vec<(u64, ThreadEventDto)>, String> {
    if after_seq >= cursor {
        return Ok(Vec::new());
    }
    let envelopes = kernel
        .read_events(&EventQuery {
            thread_id: Some(thread_id.clone()),
            after_seq: Some(after_seq),
            ..EventQuery::default()
        })
        .map_err(|error| format!("failed to read event log: {error}"))?;
    let envelopes = envelopes
        .into_iter()
        .filter(|event| event.seq <= cursor)
        .collect::<Vec<_>>();

    let mut appended = Vec::new();
    for event in &envelopes {
        if event.kind != EventKind::MessageAppended {
            continue;
        }
        let dto: agos_protocol::MessageDto = serde_json::from_value(event.payload.clone())
            .map_err(|error| format!("corrupt message.appended at seq {}: {error}", event.seq))?;
        if dto.id.is_empty() || MessageId::parse(&dto.id).is_err() {
            return Err(format!(
                "corrupt message.appended at seq {}: invalid message id",
                event.seq
            ));
        }
        Message::try_from(dto.clone())
            .map_err(|error| format!("corrupt message.appended at seq {}: {error}", event.seq))?;
        if dto.thread_id != thread_id.as_str() {
            return Err(format!(
                "corrupt message.appended at seq {}: thread_id does not match",
                event.seq
            ));
        }
        appended.push((event.seq, dto));
    }

    let mut events = Vec::new();
    for event in envelopes {
        match event.kind {
            EventKind::ModelRequested => {
                let payload: ModelRequestedPayload = serde_json::from_value(event.payload.clone())
                    .map_err(|error| {
                        format!("corrupt model.requested at seq {}: {error}", event.seq)
                    })?;
                TurnId::parse(&payload.turn_id).map_err(|error| {
                    format!(
                        "corrupt model.requested at seq {}: invalid turn_id: {error}",
                        event.seq
                    )
                })?;
                MessageId::parse(&payload.trigger_message_id).map_err(|error| {
                    format!(
                        "corrupt model.requested at seq {}: invalid trigger_message_id: {error}",
                        event.seq
                    )
                })?;
                MessageId::parse(&payload.reply_message_id).map_err(|error| {
                    format!(
                        "corrupt model.requested at seq {}: invalid reply_message_id: {error}",
                        event.seq
                    )
                })?;
                events.push((
                    event.seq,
                    ThreadEventDto::TurnStarted {
                        turn_id: payload.turn_id,
                        trigger_message_id: payload.trigger_message_id,
                        reply_message_id: payload.reply_message_id,
                    },
                ));
            }
            EventKind::ModelFailed => {
                let payload: ModelFailedPayload = serde_json::from_value(event.payload.clone())
                    .map_err(|error| {
                        format!("corrupt model.failed at seq {}: {error}", event.seq)
                    })?;
                TurnId::parse(&payload.turn_id).map_err(|error| {
                    format!(
                        "corrupt model.failed at seq {}: invalid turn_id: {error}",
                        event.seq
                    )
                })?;
                MessageId::parse(&payload.trigger_message_id).map_err(|error| {
                    format!(
                        "corrupt model.failed at seq {}: invalid trigger_message_id: {error}",
                        event.seq
                    )
                })?;
                MessageId::parse(&payload.reply_message_id).map_err(|error| {
                    format!(
                        "corrupt model.failed at seq {}: invalid reply_message_id: {error}",
                        event.seq
                    )
                })?;
                events.push((
                    event.seq,
                    ThreadEventDto::TurnFailed {
                        turn_id: payload.turn_id,
                        error: TurnFailedErrorDto {
                            agos_code: payload.error.agos_code,
                            message: payload.error.message,
                            retryable: payload.error.retryable,
                        },
                    },
                ));
            }
            EventKind::ModelResponded => {
                let payload: ModelRespondedPayload = serde_json::from_value(event.payload.clone())
                    .map_err(|error| {
                        format!("corrupt model.responded at seq {}: {error}", event.seq)
                    })?;
                TurnId::parse(&payload.turn_id).map_err(|error| {
                    format!(
                        "corrupt model.responded at seq {}: invalid turn_id: {error}",
                        event.seq
                    )
                })?;
                MessageId::parse(&payload.reply_message_id).map_err(|error| {
                    format!(
                        "corrupt model.responded at seq {}: invalid reply_message_id: {error}",
                        event.seq
                    )
                })?;
                let mut matching: Option<&agos_protocol::MessageDto> = None;
                for (seq, dto) in &appended {
                    if *seq > event.seq && dto.id == payload.reply_message_id {
                        if matching.is_some() {
                            return Err(format!(
                                "corrupt event log: multiple reply message.appended events pair with model.responded at seq {}",
                                event.seq
                            ));
                        }
                        matching = Some(dto);
                    }
                }
                let message = matching.cloned().ok_or_else(|| {
                    format!(
                        "corrupt event log: model.responded at seq {} has no matching reply message.appended after it for reply_message_id {}",
                        event.seq, payload.reply_message_id
                    )
                })?;
                events.push((
                    event.seq,
                    ThreadEventDto::TurnCompleted {
                        turn_id: payload.turn_id,
                        reply_message_id: payload.reply_message_id,
                        message,
                        finish_reason: payload.finish_reason,
                        usage: payload.usage,
                    },
                ));
            }
            _ => {}
        }
    }
    events.sort_by_key(|(seq, _)| *seq);
    Ok(events)
}
