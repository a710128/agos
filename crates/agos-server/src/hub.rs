//! Thread event hub: atomic subscribe/replay registration and live dispatch.
//!
//! Spec: docs/architecture/protocol.md, docs/architecture/persistence.md

use crate::config::LogLevel;
use crate::errors::{internal_error, map_storage_error};
use crate::id::SystemIdGenerator;
use crate::logging::Logger;
use crate::outbound::{WriterMessage, WriterSender};
use agos_domain::{EventKind, FinishReason, IdGenerator, Message, MessageId, ThreadId, TurnId};
use agos_kernel::{Kernel, ThreadTurnEvent, TurnBlockType, TurnEvent, TurnEventListener};
use agos_protocol::{
    BlockTypeDto, CodecError, ContentBlockDto, JsonRpcResponse, RequestId, RpcError,
    ThreadEventDto, ThreadEventParams, ThreadReplayCompleteParams, ThreadSubscribeResult,
    TurnFailedErrorDto, encode_line,
};
use agos_storage::EventQuery;
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

struct SubscriptionEntry {
    thread_id: ThreadId,
    connection_id: u64,
    sender: WriterSender,
}

#[derive(Default)]
struct HubState {
    subscriptions: HashMap<String, SubscriptionEntry>,
}

/// Error returned by subscription registration.
#[derive(Debug)]
pub enum SubscribeError {
    /// Reply with this JSON-RPC error on the same connection.
    Rpc(RpcError),
    /// The connection was closed while handling the subscription.
    Closed,
}

/// Shared event hub coordinating atomic subscription registration with the
/// kernel turn event listener.
pub struct EventHub {
    state: Mutex<HubState>,
    ids: Mutex<Box<dyn IdGenerator + Send>>,
    logger: Logger,
}

impl Default for EventHub {
    fn default() -> Self {
        Self::new()
    }
}

impl EventHub {
    /// Construct an empty event hub with production defaults.
    pub fn new() -> Self {
        Self::with_parts(
            Logger::new(LogLevel::Info),
            Box::new(SystemIdGenerator::new()),
        )
    }

    /// Construct an empty event hub with injected logger and ID generator.
    pub fn with_parts(logger: Logger, ids: Box<dyn IdGenerator + Send>) -> Self {
        Self {
            state: Mutex::new(HubState::default()),
            ids: Mutex::new(ids),
            logger,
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
    ) -> Result<(), SubscribeError> {
        let mut state = lock_state(&self.state);
        let cursor = kernel
            .storage()
            .last_seq()
            .map_err(|error| SubscribeError::Rpc(map_storage_error(error)))?;
        let replay = match after_seq {
            Some(after_seq) => {
                synthesize_replay(kernel, &thread_id, after_seq, cursor).map_err(|detail| {
                    SubscribeError::Rpc(internal_error(format!(
                        "failed to replay thread events: {detail}"
                    )))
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
            SubscribeError::Rpc(internal_error(format!(
                "failed to encode subscribe result: {error}"
            )))
        })?;
        let response_line = encode_line(&response).map_err(|error| {
            SubscribeError::Rpc(match &error {
                CodecError::LineTooLong { .. } => {
                    internal_error("response exceeds 1 MiB line limit")
                }
                _ => internal_error(format!("failed to encode response: {error}")),
            })
        })?;
        let mut lines = Vec::with_capacity(replay.len() + 2);
        lines.push(response_line);
        for (seq, event) in replay {
            let params = ThreadEventParams {
                subscription_id: subscription_id.clone(),
                thread_id: thread_id.to_string(),
                seq,
                event,
            };
            let notification = params.into_notification().map_err(|error| {
                self.close_for_notification_error(
                    &sender,
                    format!("failed to encode v0.thread.event notification: {error}"),
                )
            })?;
            let line = encode_line(&notification).map_err(|error| {
                self.close_for_notification_error(
                    &sender,
                    notification_line_limit_message("v0.thread.event", &thread_id, &error),
                )
            })?;
            lines.push(line);
        }
        let complete = ThreadReplayCompleteParams {
            subscription_id: subscription_id.clone(),
            thread_id: thread_id.to_string(),
            cursor,
        }
        .into_notification()
        .map_err(|error| {
            self.close_for_notification_error(
                &sender,
                format!("failed to encode v0.thread.replay_complete: {error}"),
            )
        })?;
        let complete_line = encode_line(&complete).map_err(|error| {
            self.close_for_notification_error(
                &sender,
                notification_line_limit_message("v0.thread.replay_complete", &thread_id, &error),
            )
        })?;
        lines.push(complete_line);

        for line in lines {
            if sender.send(WriterMessage::Line(line)).is_err() {
                return Err(SubscribeError::Closed);
            }
        }
        state.subscriptions.insert(
            subscription_id,
            SubscriptionEntry {
                thread_id,
                connection_id,
                sender,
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

    /// Number of currently active subscriptions across all connections.
    pub fn active_subscription_count(&self) -> usize {
        lock_state(&self.state).subscriptions.len()
    }

    fn close_for_notification_error(
        &self,
        sender: &WriterSender,
        detail: String,
    ) -> SubscribeError {
        self.logger.error(detail);
        let _ = sender.send(WriterMessage::Close);
        SubscribeError::Closed
    }
}

impl TurnEventListener for EventHub {
    fn on_turn_event(&self, event: &ThreadTurnEvent) {
        let Some(dto) = turn_event_to_dto(&event.event) else {
            return;
        };
        let mut state = lock_state(&self.state);
        if state.subscriptions.is_empty() {
            return;
        }
        let mut failed_connections = Vec::new();
        for (subscription_id, entry) in &state.subscriptions {
            if entry.thread_id != event.thread_id {
                continue;
            }
            let params = ThreadEventParams {
                subscription_id: subscription_id.clone(),
                thread_id: entry.thread_id.to_string(),
                seq: event.event_seq,
                event: dto.clone(),
            };
            let notification = match params.into_notification() {
                Ok(notification) => notification,
                Err(error) => {
                    if !failed_connections.contains(&entry.connection_id) {
                        self.logger.error(format!(
                            "failed to encode v0.thread.event notification for thread {} on connection {}: {error}; closing connection",
                            entry.thread_id, entry.connection_id
                        ));
                        let _ = entry.sender.send(WriterMessage::Close);
                        failed_connections.push(entry.connection_id);
                    }
                    continue;
                }
            };
            let line = match encode_line(&notification) {
                Ok(line) => line,
                Err(error) => {
                    if !failed_connections.contains(&entry.connection_id) {
                        self.logger
                            .error(notification_line_limit_message_with_connection(
                                "v0.thread.event",
                                &entry.thread_id,
                                entry.connection_id,
                                &error,
                            ));
                        let _ = entry.sender.send(WriterMessage::Close);
                        failed_connections.push(entry.connection_id);
                    }
                    continue;
                }
            };
            if entry.sender.send(WriterMessage::Line(line)).is_err() {
                failed_connections.push(entry.connection_id);
            }
        }
        if !failed_connections.is_empty() {
            state
                .subscriptions
                .retain(|_, entry| !failed_connections.contains(&entry.connection_id));
        }
    }
}

fn notification_line_limit_message(
    method: &str,
    thread_id: &ThreadId,
    error: &CodecError,
) -> String {
    match error {
        CodecError::LineTooLong { .. } => format!(
            "{method} notification exceeds 1 MiB line limit for thread {thread_id}; closing connection"
        ),
        _ => format!(
            "failed to encode {method} notification for thread {thread_id}: {error}; closing connection"
        ),
    }
}

fn notification_line_limit_message_with_connection(
    method: &str,
    thread_id: &ThreadId,
    connection_id: u64,
    error: &CodecError,
) -> String {
    match error {
        CodecError::LineTooLong { .. } => format!(
            "{method} notification exceeds 1 MiB line limit for thread {thread_id} on connection {connection_id}; closing connection"
        ),
        _ => format!(
            "failed to encode {method} notification for thread {thread_id} on connection {connection_id}: {error}; closing connection"
        ),
    }
}

fn lock_state(state: &Mutex<HubState>) -> MutexGuard<'_, HubState> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

fn lock_ids(
    ids: &Mutex<Box<dyn IdGenerator + Send>>,
) -> MutexGuard<'_, Box<dyn IdGenerator + Send>> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use agos_domain::{ContentBlock, DeterministicIdGenerator, MessageSource, Provenance};
    use agos_kernel::{KernelConfig, SendMessageRequest, SystemClock};
    use agos_model::{
        FinishReason, ModelDriver, ModelError, ModelEvent, ModelRequest, ModelStream,
    };
    use agos_storage::Storage;
    use std::sync::Arc;
    use std::sync::mpsc::{self, Receiver};
    use std::time::Duration;

    struct GateDriver {
        entered: Mutex<Option<mpsc::Sender<()>>>,
        release: Mutex<Option<Receiver<()>>>,
    }

    impl ModelDriver for GateDriver {
        fn driver_name(&self) -> &str {
            "gate"
        }

        fn stream(&self, _request: ModelRequest) -> Result<Box<dyn ModelStream>, ModelError> {
            if let Some(entered) = self
                .entered
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
            {
                let _ = entered.send(());
            }
            let release = self
                .release
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
                .ok_or_else(|| ModelError::driver("gate already used"))?;
            Ok(Box::new(GatedStream {
                release: Some(release),
                step: 0,
            }))
        }
    }

    struct GatedStream {
        release: Option<Receiver<()>>,
        step: u8,
    }

    impl ModelStream for GatedStream {
        fn next_event(&mut self) -> Option<ModelEvent> {
            if let Some(release) = self.release.take() {
                let _ = release.recv();
            }
            match self.step {
                0 => {
                    self.step = 1;
                    Some(ModelEvent::TextDelta {
                        delta: "gated".to_owned(),
                    })
                }
                1 => {
                    self.step = 2;
                    Some(ModelEvent::Completed {
                        finish_reason: FinishReason::Stop,
                        usage: None,
                    })
                }
                _ => None,
            }
        }
    }

    fn values_push_message(values: &mut Vec<Value>, message: WriterMessage) {
        match message {
            WriterMessage::Line(line) => {
                let body = line.strip_suffix(b"\n").unwrap_or(&line);
                values.push(serde_json::from_slice(body).expect("queued line JSON"));
            }
            WriterMessage::Close => panic!("unexpected writer Close"),
        }
    }

    #[test]
    fn subscribe_replay_live_boundary_filters_seq_equal_cursor_ephemeral_events() {
        // INV-PROTO-4: atomic cursor snapshot and replay selection while a live
        // turn is in flight; ephemeral block/delta events at seq == cursor are
        // not replayed or pushed live, and live events after cursor follow
        // replay_complete in order.
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let driver = Arc::new(GateDriver {
            entered: Mutex::new(Some(entered_tx)),
            release: Mutex::new(Some(release_rx)),
        });
        let kernel = Arc::new(Kernel::new(KernelConfig::new(
            Storage::open_in_memory().expect("storage"),
            driver,
            Arc::new(SystemClock),
            Box::new(DeterministicIdGenerator::new(1_700_000_000_000)),
        )));
        let bot = kernel.create_bot(None).expect("bot");
        let thread = kernel.create_thread(bot.id(), None).expect("thread");
        let hub = Arc::new(EventHub::with_parts(
            Logger::new(LogLevel::Error),
            Box::new(DeterministicIdGenerator::new(1_700_000_000_000)),
        ));
        kernel.add_turn_listener(Arc::clone(&hub) as Arc<dyn TurnEventListener>);
        let message = MessageSource::Client {
            client_id: "cli".to_owned(),
        };
        let provenance = Provenance::Client {
            client_id: "cli".to_owned(),
        };
        let outcome = kernel
            .send_message(SendMessageRequest::new(
                thread.id().clone(),
                message,
                vec![ContentBlock::text("hello", provenance)],
            ))
            .expect("send message");
        assert!(!outcome.deduplicated);

        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("driver entered");
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        loop {
            let stored = kernel
                .read_events(&agos_storage::EventQuery::default())
                .expect("events");
            if stored
                .iter()
                .any(|event| event.kind == agos_domain::EventKind::ModelRequested)
            {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "model.requested not persisted"
            );
            std::thread::sleep(Duration::from_millis(5));
        }

        let (tx, rx) = mpsc::channel();
        hub.subscribe(
            kernel.as_ref(),
            1,
            tx,
            RequestId::from("sub"),
            thread.id().clone(),
            Some(0),
        )
        .expect("subscribe during in-flight turn");
        let cursor = kernel.storage().last_seq().expect("cursor");
        assert_eq!(hub.active_subscription_count(), 1);
        release_tx.send(()).expect("release driver");
        let mut messages = Vec::new();
        while messages.len() < 6 {
            match rx.recv_timeout(Duration::from_secs(2)) {
                Ok(message) => {
                    values_push_message(&mut messages, message);
                }
                Err(error) => {
                    panic!("timed out waiting for hub messages: {error}; got {messages:?}")
                }
            }
        }
        assert_eq!(messages.len(), 6, "unexpected messages: {messages:?}");
        assert_eq!(messages[0]["id"], Value::from("sub"));
        assert_eq!(messages[0]["result"]["cursor"], Value::from(cursor));
        assert_eq!(messages[1]["method"], Value::from("v0.thread.event"));
        assert_eq!(
            messages[1]["params"]["event"]["type"],
            Value::from("turn.started")
        );
        assert_eq!(
            messages[2]["method"],
            Value::from("v0.thread.replay_complete")
        );
        assert_eq!(messages[2]["params"]["cursor"], Value::from(cursor));
        assert_eq!(messages[3]["method"], Value::from("v0.thread.event"));
        assert_eq!(
            messages[3]["params"]["event"]["type"],
            Value::from("turn.block.started")
        );
        assert_eq!(messages[4]["method"], Value::from("v0.thread.event"));
        assert_eq!(
            messages[4]["params"]["event"]["type"],
            Value::from("turn.text.delta")
        );
        assert_eq!(messages[5]["method"], Value::from("v0.thread.event"));
        assert_eq!(
            messages[5]["params"]["event"]["type"],
            Value::from("turn.completed")
        );
        assert!(
            messages[3..].iter().all(|value| value["params"]["seq"]
                .as_u64()
                .is_some_and(|seq| seq > cursor)),
            "live thread_seq events advance after subscription: {messages:?}"
        );

        hub.cleanup_connection(1);
        assert_eq!(hub.active_subscription_count(), 0);
    }
}
