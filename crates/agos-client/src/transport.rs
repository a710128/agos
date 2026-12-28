//! UDS transport with a reader thread, request multiplexing, and subscription dispatch.
//!
//! Spec: docs/architecture/protocol.md

use crate::error::{ClientError, RpcErrorDetails};
use crate::subscription::SubscriptionEvent;
use agos_protocol::{
    CodecError, JsonRpcMessage, JsonRpcNotification, JsonRpcRequest, JsonRpcResponse, LineFramer,
    METHOD_THREAD_EVENT, METHOD_THREAD_REPLAY_COMPLETE, RequestId, RpcError, ThreadEventParams,
    ThreadReplayCompleteParams, decode_message, encode_line,
};
use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

pub(crate) type SubscriptionCloseState = Arc<Mutex<Option<ClientError>>>;
pub(crate) type SubscriptionReceiver = Receiver<SubscriberItem>;

pub(crate) enum SubscriberItem {
    Event(SubscriptionEvent),
    Closed(ClientError),
}

pub(crate) struct Subscriber {
    sender: Sender<SubscriberItem>,
    close_state: SubscriptionCloseState,
}

struct PendingRequest {
    sender: Sender<Result<JsonRpcResponse, ClientError>>,
}

#[derive(Default)]
struct State {
    closed: Option<ClientError>,
    pending: HashMap<RequestId, PendingRequest>,
    subscriptions: HashMap<String, Subscriber>,
    orphans: HashMap<String, Vec<SubscriptionEvent>>,
    closed_subscriptions: HashSet<String>,
    timed_out: HashSet<RequestId>,
    next_id: u64,
}

pub(crate) struct Shared {
    state: Mutex<State>,
    writer: Mutex<UnixStream>,
}

pub(crate) fn subscription_closed_error(subscription_id: &str) -> ClientError {
    ClientError::SubscriptionClosed {
        subscription_id: subscription_id.to_owned(),
    }
}

fn lock_state(state: &Mutex<State>) -> std::sync::MutexGuard<'_, State> {
    state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn lock_writer(writer: &Mutex<UnixStream>) -> std::sync::MutexGuard<'_, UnixStream> {
    writer
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn lock_close_state(
    state: &Mutex<Option<ClientError>>,
) -> std::sync::MutexGuard<'_, Option<ClientError>> {
    state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn rpc_error_to_client(error: RpcError) -> ClientError {
    if error.is_application() {
        match error.application_data() {
            Ok(data) => ClientError::Rpc(RpcErrorDetails {
                code: error.code,
                message: error.message,
                agos_code: Some(data.agos_code),
                retryable: Some(data.retryable),
            }),
            Err(validation) => ClientError::Protocol {
                message: format!("invalid application error data: {validation}"),
            },
        }
    } else {
        ClientError::Rpc(RpcErrorDetails {
            code: error.code,
            message: error.message,
            agos_code: None,
            retryable: None,
        })
    }
}

impl Shared {
    pub(crate) fn new(writer: UnixStream) -> Self {
        Self {
            state: Mutex::new(State::default()),
            writer: Mutex::new(writer),
        }
    }

    pub(crate) fn next_request_id(&self) -> RequestId {
        let mut state = lock_state(&self.state);
        loop {
            let id = state.next_id;
            state.next_id = state.next_id.wrapping_add(1);
            let request_id = RequestId::from(id);
            if !state.pending.contains_key(&request_id) && !state.timed_out.contains(&request_id) {
                return request_id;
            }
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        lock_state(&self.state).closed.is_some()
    }

    pub(crate) fn send_request(
        &self,
        request: JsonRpcRequest,
        timeout: Option<Duration>,
    ) -> Result<JsonRpcResponse, ClientError> {
        let request_id = request.id.clone();
        let method = request.method.clone();
        let encoded = encode_line(&request).map_err(ClientError::Framing)?;
        let receiver = {
            let mut state = lock_state(&self.state);
            if let Some(error) = &state.closed {
                return Err(error.clone());
            }
            if state.pending.contains_key(&request_id) || state.timed_out.contains(&request_id) {
                return Err(ClientError::DuplicateRequestId { id: request_id });
            }
            let (sender, receiver) = mpsc::channel();
            state
                .pending
                .insert(request_id.clone(), PendingRequest { sender });
            receiver
        };

        {
            let mut writer = lock_writer(&self.writer);
            if let Err(error) = writer.write_all(&encoded).and_then(|()| writer.flush()) {
                drop(writer);
                let error = ClientError::Io {
                    operation: "write",
                    message: error.to_string(),
                };
                self.fail_connection(error.clone());
                return Err(error);
            }
        }

        let received = match timeout {
            Some(duration) => match receiver.recv_timeout(duration) {
                Ok(result) => result,
                Err(RecvTimeoutError::Timeout) => {
                    let mut state = lock_state(&self.state);
                    if state.pending.remove(&request_id).is_some() {
                        state.timed_out.insert(request_id);
                    }
                    return Err(ClientError::Timeout {
                        method,
                        timeout: duration,
                    });
                }
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(self.response_channel_closed_error());
                }
            },
            None => match receiver.recv() {
                Ok(result) => result,
                Err(_) => return Err(self.response_channel_closed_error()),
            },
        };

        let response = received?;
        match response {
            JsonRpcResponse::Error { error, .. } => Err(rpc_error_to_client(error)),
            JsonRpcResponse::Success { .. } => Ok(response),
        }
    }

    fn response_channel_closed_error(&self) -> ClientError {
        lock_state(&self.state)
            .closed
            .clone()
            .unwrap_or_else(|| ClientError::ConnectionClosed {
                message: "response channel closed".to_owned(),
            })
    }

    pub(crate) fn register_subscription(
        &self,
        subscription_id: String,
    ) -> Result<(SubscriptionReceiver, SubscriptionCloseState), ClientError> {
        let mut state = lock_state(&self.state);
        if let Some(error) = &state.closed {
            return Err(error.clone());
        }
        if state.subscriptions.contains_key(&subscription_id)
            || state.closed_subscriptions.contains(&subscription_id)
        {
            return Err(ClientError::Protocol {
                message: format!("subscription id {subscription_id} is already active or closed"),
            });
        }
        let (sender, receiver) = mpsc::channel();
        let close_state = Arc::new(Mutex::new(None));
        if let Some(orphans) = state.orphans.remove(&subscription_id) {
            for event in orphans {
                let _ = sender.send(SubscriberItem::Event(event));
            }
        }
        state.subscriptions.insert(
            subscription_id,
            Subscriber {
                sender,
                close_state: Arc::clone(&close_state),
            },
        );
        Ok((receiver, close_state))
    }

    pub(crate) fn close_local_subscription(&self, subscription_id: &str) {
        let mut state = lock_state(&self.state);
        state
            .closed_subscriptions
            .insert(subscription_id.to_owned());
        state.orphans.remove(subscription_id);
        if let Some(subscriber) = state.subscriptions.remove(subscription_id) {
            let error = subscription_closed_error(subscription_id);
            *lock_close_state(&subscriber.close_state) = Some(error.clone());
            let _ = subscriber.sender.send(SubscriberItem::Closed(error));
        }
    }

    pub(crate) fn fail_connection(&self, error: ClientError) {
        {
            let mut state = lock_state(&self.state);
            if state.closed.is_none() {
                state.closed = Some(error.clone());
                let pending = std::mem::take(&mut state.pending);
                for (_, request) in pending {
                    let _ = request.sender.send(Err(error.clone()));
                }
                let subscriptions = std::mem::take(&mut state.subscriptions);
                for (_, subscriber) in subscriptions {
                    *lock_close_state(&subscriber.close_state) = Some(error.clone());
                    let _ = subscriber
                        .sender
                        .send(SubscriberItem::Closed(error.clone()));
                }
                state.orphans.clear();
                state.timed_out.clear();
            }
        }
        let writer = lock_writer(&self.writer);
        let _ = writer.shutdown(Shutdown::Both);
    }

    fn dispatch_response(&self, response: JsonRpcResponse) -> Result<(), ClientError> {
        let id = response.id().clone();
        let pending = lock_state(&self.state).pending.remove(&id);
        if let Some(pending) = pending {
            let _ = pending.sender.send(Ok(response));
            return Ok(());
        }
        let mut state = lock_state(&self.state);
        if state.timed_out.remove(&id) {
            return Ok(());
        }
        Err(ClientError::UnexpectedResponseId { id })
    }

    fn dispatch_notification(&self, notification: JsonRpcNotification) -> Result<(), ClientError> {
        match notification.method.as_str() {
            METHOD_THREAD_EVENT => {
                let params: ThreadEventParams =
                    notification
                        .params_as()
                        .map_err(|error| ClientError::Protocol {
                            message: format!("invalid v0.thread.event params: {error}"),
                        })?;
                let subscription_id = params.subscription_id.clone();
                self.dispatch_event(subscription_id, SubscriptionEvent::Event(Box::new(params)));
                Ok(())
            }
            METHOD_THREAD_REPLAY_COMPLETE => {
                let params: ThreadReplayCompleteParams =
                    notification
                        .params_as()
                        .map_err(|error| ClientError::Protocol {
                            message: format!("invalid v0.thread.replay_complete params: {error}"),
                        })?;
                let subscription_id = params.subscription_id.clone();
                self.dispatch_event(subscription_id, SubscriptionEvent::ReplayComplete(params));
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn dispatch_event(&self, subscription_id: String, event: SubscriptionEvent) {
        let mut state = lock_state(&self.state);
        if let Some(subscriber) = state.subscriptions.get(&subscription_id) {
            let _ = subscriber.sender.send(SubscriberItem::Event(event));
        } else if !state.closed_subscriptions.contains(&subscription_id) {
            state
                .orphans
                .entry(subscription_id)
                .or_default()
                .push(event);
        }
    }
}

fn process_line(shared: &Shared, line: &[u8]) -> Result<(), ClientError> {
    let message = match decode_message(line) {
        Ok(message) => message,
        Err(
            error @ (CodecError::LineTooLong { .. }
            | CodecError::InvalidUtf8
            | CodecError::EmbeddedNewline
            | CodecError::CrlfNotSupported),
        ) => return Err(ClientError::Framing(error)),
        Err(error) => {
            return Err(ClientError::Protocol {
                message: format!("invalid JSON-RPC message: {error}"),
            });
        }
    };
    match message {
        JsonRpcMessage::Response(response) => shared.dispatch_response(response),
        JsonRpcMessage::Notification(notification) => shared.dispatch_notification(notification),
        JsonRpcMessage::Request(_) => Err(ClientError::Protocol {
            message: "server sent a JSON-RPC request to a client".to_owned(),
        }),
    }
}

fn read_loop(mut reader: UnixStream, shared: Arc<Shared>) {
    let mut framer = LineFramer::new();
    let mut buffer = [0_u8; 8192];
    loop {
        if shared.is_closed() {
            return;
        }
        match reader.read(&mut buffer) {
            Ok(0) => {
                let partial_line_bytes = framer.buffered().len();
                shared.fail_connection(ClientError::UnexpectedEof { partial_line_bytes });
                return;
            }
            Ok(read) => {
                let batch = framer.push(&buffer[..read]);
                for line in batch.lines {
                    if let Err(error) = process_line(&shared, &line) {
                        shared.fail_connection(error);
                        return;
                    }
                    if shared.is_closed() {
                        return;
                    }
                }
                if let Some(error) = batch.error {
                    shared.fail_connection(ClientError::Framing(error));
                    return;
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => {
                shared.fail_connection(ClientError::Io {
                    operation: "read",
                    message: error.to_string(),
                });
                return;
            }
        }
    }
}

pub(crate) fn spawn_reader(
    reader: UnixStream,
    shared: Arc<Shared>,
) -> std::io::Result<thread::JoinHandle<()>> {
    thread::Builder::new()
        .name("agos-client-reader".to_owned())
        .spawn(move || read_loop(reader, shared))
}
