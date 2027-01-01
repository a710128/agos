//! Synchronous UDS JSON-RPC client with subscriptions and snapshot helpers.
//!
//! Spec: docs/architecture/protocol.md

use agos_domain::{Delivery, MessageId, SubscriptionId, ThreadId};
use agos_protocol::{
    BotCreateParams, BotCreateResult, BotDeleteParams, BotDeleteResult, BotGetParams, BotGetResult,
    RequestId, RpcError, RpcMessage, RpcResponse, RpcResponseBody, SchedulerMetricsParams,
    SchedulerMetricsResult, THREAD_EVENT_METHOD, ThreadBackgroundParams, ThreadBackgroundResult,
    ThreadCreateParams, ThreadCreateResult, ThreadDeleteParams, ThreadDeleteResult,
    ThreadEventNotification, ThreadForkParams, ThreadForkResult, ThreadGetParams, ThreadGetResult,
    ThreadInboxCancelParams, ThreadInboxCancelResult, ThreadInboxParams, ThreadInboxQueueParams,
    ThreadInboxQueueResult, ThreadInboxResult, ThreadInboxSteerParams, ThreadInboxSteerResult,
    ThreadInterruptParams, ThreadInterruptResult, ThreadSendParams, ThreadSendResult,
    ThreadSubscribeParams, ThreadSubscribeResult, ThreadTerminateParams, ThreadTerminateResult,
    ThreadUnsubscribeParams, ThreadUnsubscribeResult, encode_line, parse_line,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::Duration;

/// Client transport/protocol error.
#[derive(Debug, Clone, PartialEq)]
pub enum ClientError {
    /// Socket connection or IO failure.
    Io(String),
    /// NDJSON framing/protocol parse failure.
    Protocol(String),
    /// JSON-RPC error response.
    Rpc(RpcError),
    /// Request timed out.
    Timeout,
    /// Request was cancelled locally.
    Cancelled,
    /// Connection closed before a response arrived.
    Disconnected,
    /// Result/params serialization failure.
    Serde(String),
}

impl ClientError {
    /// Pollable semantic error code if this error came from a server RPC error.
    pub fn rpc_error(&self) -> Option<&RpcError> {
        match self {
            Self::Rpc(error) => Some(error),
            _ => None,
        }
    }
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(message) => write!(f, "io error: {message}"),
            Self::Protocol(message) => write!(f, "protocol error: {message}"),
            Self::Rpc(error) => write!(f, "rpc error: {}", error.message),
            Self::Timeout => f.write_str("request timed out"),
            Self::Cancelled => f.write_str("request cancelled"),
            Self::Disconnected => f.write_str("connection closed"),
            Self::Serde(message) => write!(f, "serialization error: {message}"),
        }
    }
}

impl std::error::Error for ClientError {}

#[derive(Default)]
struct BufferState {
    events: VecDeque<ThreadEventNotification>,
    closed: bool,
}

struct SubscriptionBuffer {
    state: Mutex<BufferState>,
    cv: Condvar,
}

impl SubscriptionBuffer {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(BufferState::default()),
            cv: Condvar::new(),
        })
    }

    fn push(&self, event: ThreadEventNotification) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.events.push_back(event);
        self.cv.notify_all();
    }

    fn close(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.closed = true;
        self.cv.notify_all();
    }

    fn drain(&self) -> Vec<ThreadEventNotification> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.events.drain(..).collect()
    }

    fn pop_wait(&self, timeout: Option<Duration>) -> Option<ThreadEventNotification> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            if let Some(event) = state.events.pop_front() {
                return Some(event);
            }
            if state.closed {
                return None;
            }
            match timeout {
                None => {
                    state = self.cv.wait(state).unwrap_or_else(PoisonError::into_inner);
                }
                Some(duration) => {
                    let deadline = std::time::Instant::now() + duration;
                    let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                    if remaining.is_zero() {
                        return None;
                    }
                    let (guard, wait) = self
                        .cv
                        .wait_timeout(state, remaining)
                        .unwrap_or_else(PoisonError::into_inner);
                    state = guard;
                    if wait.timed_out() && state.events.is_empty() {
                        return None;
                    }
                }
            }
        }
    }
}

#[derive(Default)]
struct NotifyState {
    subscriptions: BTreeMap<SubscriptionId, Arc<SubscriptionBuffer>>,
    unclaimed: BTreeMap<SubscriptionId, Vec<ThreadEventNotification>>,
}

type PendingSender = Sender<Result<RpcResponse, ClientError>>;

struct ClientState {
    writer: Mutex<UnixStream>,
    pending: Mutex<BTreeMap<RequestId, PendingSender>>,
    notify: Mutex<NotifyState>,
    next_id: AtomicI64,
    closed: AtomicBool,
}

impl ClientState {
    fn fail_all(&self) {
        self.closed.store(true, Ordering::SeqCst);
        let pending: Vec<PendingSender> = {
            let mut guard = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *guard).into_values().collect()
        };
        for sender in pending {
            let _ = sender.send(Err(ClientError::Disconnected));
        }
        let buffers: Vec<Arc<SubscriptionBuffer>> = {
            let mut guard = self.notify.lock().unwrap_or_else(PoisonError::into_inner);
            guard.unclaimed.clear();
            guard.subscriptions.values().cloned().collect()
        };
        for buffer in buffers {
            buffer.close();
        }
    }

    fn dispatch_message(&self, message: RpcMessage) {
        match message {
            RpcMessage::Response(response) => {
                let sender = {
                    let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
                    pending.remove(&response.id)
                };
                if let Some(sender) = sender {
                    let result = match &response.body {
                        RpcResponseBody::Result(_) => Ok(response),
                        RpcResponseBody::Error(error) => Err(ClientError::Rpc(error.clone())),
                    };
                    let _ = sender.send(result);
                }
            }
            RpcMessage::Notification(notification) => {
                if notification.method != THREAD_EVENT_METHOD {
                    return;
                }
                let Ok(event) = ThreadEventNotification::from_notification(&notification) else {
                    return;
                };
                let subscription_id = event.subscription_id.clone();
                let target = {
                    let notify = self.notify.lock().unwrap_or_else(PoisonError::into_inner);
                    notify.subscriptions.get(&subscription_id).cloned()
                };
                if let Some(buffer) = target {
                    buffer.push(event);
                } else {
                    let mut notify = self.notify.lock().unwrap_or_else(PoisonError::into_inner);
                    notify
                        .unclaimed
                        .entry(subscription_id)
                        .or_default()
                        .push(event);
                }
            }
            RpcMessage::Request(_) => {}
        }
    }
}

/// Connected Agos client.
pub struct Client {
    state: Arc<ClientState>,
    owned: bool,
}

impl Drop for Client {
    fn drop(&mut self) {
        if self.owned {
            let _ = self
                .state
                .writer
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .shutdown(std::net::Shutdown::Both);
            self.state.fail_all();
        }
    }
}

impl Client {
    /// Connect to a Unix domain socket.
    pub fn connect(path: impl AsRef<Path>) -> Result<Self, ClientError> {
        let stream = UnixStream::connect(path.as_ref()).map_err(|error| {
            ClientError::Io(format!("connect {}: {error}", path.as_ref().display()))
        })?;
        let writer = stream
            .try_clone()
            .map_err(|error| ClientError::Io(format!("clone socket: {error}")))?;
        let state = Arc::new(ClientState {
            writer: Mutex::new(writer),
            pending: Mutex::new(BTreeMap::new()),
            notify: Mutex::new(NotifyState::default()),
            next_id: AtomicI64::new(1),
            closed: AtomicBool::new(false),
        });
        let reader_state = Arc::clone(&state);
        std::thread::Builder::new()
            .name("agos-cli-reader".to_owned())
            .spawn(move || reader_loop(stream, reader_state))
            .map_err(|error| ClientError::Io(format!("spawn reader: {error}")))?;
        Ok(Self { state, owned: true })
    }

    /// Send a raw JSON-RPC request and wait for its result value.
    pub fn request(
        &self,
        method: &str,
        params: Option<Value>,
        timeout: Option<Duration>,
    ) -> Result<Value, ClientError> {
        let (id, result) = self.request_with_id(method, params, timeout)?;
        let _ = id;
        match result? {
            RpcResponseBody::Result(value) => Ok(value),
            RpcResponseBody::Error(error) => Err(ClientError::Rpc(error)),
        }
    }

    fn request_with_id(
        &self,
        method: &str,
        params: Option<Value>,
        timeout: Option<Duration>,
    ) -> Result<(RequestId, Result<RpcResponseBody, ClientError>), ClientError> {
        if self.state.closed.load(Ordering::SeqCst) {
            return Err(ClientError::Disconnected);
        }
        let number = self.state.next_id.fetch_add(1, Ordering::SeqCst);
        let id = RequestId::Number(number);
        let request = agos_protocol::RpcRequest::new(id.clone(), method, params);
        let line = encode_line(&RpcMessage::Request(request))
            .map_err(|error| ClientError::Protocol(error.to_string()))?;
        let (tx, rx) = mpsc::channel();
        {
            let mut pending = self
                .state
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            pending.insert(id.clone(), tx);
        }
        {
            let mut writer = self
                .state
                .writer
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Err(error) = writer
                .write_all(line.as_bytes())
                .and_then(|_| writer.flush())
            {
                let mut pending = self
                    .state
                    .pending
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                pending.remove(&id);
                return Err(ClientError::Io(error.to_string()));
            }
        }
        let received = match timeout {
            Some(duration) => match rx.recv_timeout(duration) {
                Ok(result) => result,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    let mut pending = self
                        .state
                        .pending
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    pending.remove(&id);
                    return Err(ClientError::Timeout);
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => return Err(ClientError::Disconnected),
            },
            None => rx.recv().map_err(|_| ClientError::Disconnected)?,
        };
        let body = match received {
            Ok(response) => Ok(response.body),
            Err(error) => Err(error),
        };
        Ok((id, body))
    }

    /// Cancel one in-flight request by id; returns whether it was pending.
    pub fn cancel(&self, id: &RequestId) -> bool {
        let removed = {
            let mut pending = self
                .state
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            pending.remove(id)
        };
        match removed {
            Some(sender) => {
                let _ = sender.send(Err(ClientError::Cancelled));
                true
            }
            None => false,
        }
    }

    fn call<T: Serialize, R: DeserializeOwned>(
        &self,
        method: &str,
        params: &T,
        timeout: Option<Duration>,
    ) -> Result<R, ClientError> {
        let params_value =
            serde_json::to_value(params).map_err(|error| ClientError::Serde(error.to_string()))?;
        let value = self.request(method, Some(params_value), timeout)?;
        serde_json::from_value(value).map_err(|error| ClientError::Serde(error.to_string()))
    }

    /// `v0.bot.create`.
    pub fn bot_create(
        &self,
        params: &BotCreateParams,
        timeout: Option<Duration>,
    ) -> Result<BotCreateResult, ClientError> {
        self.call("v0.bot.create", params, timeout)
    }

    /// `v0.bot.get`.
    pub fn bot_get(
        &self,
        bot_id: &agos_domain::BotId,
        timeout: Option<Duration>,
    ) -> Result<BotGetResult, ClientError> {
        self.call(
            "v0.bot.get",
            &BotGetParams {
                bot_id: bot_id.clone(),
            },
            timeout,
        )
    }

    /// `v0.bot.delete`.
    pub fn bot_delete(
        &self,
        bot_id: &agos_domain::BotId,
        timeout: Option<Duration>,
    ) -> Result<BotDeleteResult, ClientError> {
        self.call(
            "v0.bot.delete",
            &BotDeleteParams {
                bot_id: bot_id.clone(),
            },
            timeout,
        )
    }

    /// `v0.thread.create`.
    pub fn thread_create(
        &self,
        params: &ThreadCreateParams,
        timeout: Option<Duration>,
    ) -> Result<ThreadCreateResult, ClientError> {
        self.call("v0.thread.create", params, timeout)
    }

    /// `v0.thread.get`.
    pub fn thread_get(
        &self,
        params: &ThreadGetParams,
        timeout: Option<Duration>,
    ) -> Result<ThreadGetResult, ClientError> {
        self.call("v0.thread.get", params, timeout)
    }

    /// `v0.thread.send`.
    pub fn thread_send(
        &self,
        params: &ThreadSendParams,
        timeout: Option<Duration>,
    ) -> Result<ThreadSendResult, ClientError> {
        self.call("v0.thread.send", params, timeout)
    }

    /// `v0.thread.terminate`.
    pub fn thread_terminate(
        &self,
        thread_id: &ThreadId,
        reason: Option<String>,
        timeout: Option<Duration>,
    ) -> Result<ThreadTerminateResult, ClientError> {
        self.call(
            "v0.thread.terminate",
            &ThreadTerminateParams {
                thread_id: thread_id.clone(),
                reason,
            },
            timeout,
        )
    }

    /// `v0.thread.delete`.
    pub fn thread_delete(
        &self,
        thread_id: &ThreadId,
        reason: Option<String>,
        timeout: Option<Duration>,
    ) -> Result<ThreadDeleteResult, ClientError> {
        self.call(
            "v0.thread.delete",
            &ThreadDeleteParams {
                thread_id: thread_id.clone(),
                reason,
            },
            timeout,
        )
    }

    /// `v0.thread.interrupt`.
    pub fn thread_interrupt(
        &self,
        thread_id: &ThreadId,
        reason: Option<String>,
        timeout: Option<Duration>,
    ) -> Result<ThreadInterruptResult, ClientError> {
        self.call(
            "v0.thread.interrupt",
            &ThreadInterruptParams {
                thread_id: thread_id.clone(),
                reason,
            },
            timeout,
        )
    }

    /// `v0.thread.background`.
    pub fn thread_background(
        &self,
        thread_id: &ThreadId,
        timeout: Option<Duration>,
    ) -> Result<ThreadBackgroundResult, ClientError> {
        self.call(
            "v0.thread.background",
            &ThreadBackgroundParams {
                thread_id: thread_id.clone(),
            },
            timeout,
        )
    }

    /// `v0.thread.fork`.
    pub fn thread_fork(
        &self,
        params: &ThreadForkParams,
        timeout: Option<Duration>,
    ) -> Result<ThreadForkResult, ClientError> {
        self.call("v0.thread.fork", params, timeout)
    }

    /// `v0.thread.inbox`.
    pub fn thread_inbox(
        &self,
        thread_id: &ThreadId,
        timeout: Option<Duration>,
    ) -> Result<ThreadInboxResult, ClientError> {
        self.call(
            "v0.thread.inbox",
            &ThreadInboxParams {
                thread_id: thread_id.clone(),
            },
            timeout,
        )
    }

    /// `v0.thread.inbox.cancel`.
    pub fn thread_inbox_cancel(
        &self,
        thread_id: &ThreadId,
        inbox_id: &MessageId,
        timeout: Option<Duration>,
    ) -> Result<ThreadInboxCancelResult, ClientError> {
        self.call(
            "v0.thread.inbox.cancel",
            &ThreadInboxCancelParams {
                thread_id: thread_id.clone(),
                inbox_id: inbox_id.clone(),
            },
            timeout,
        )
    }

    /// `v0.thread.inbox.steer`.
    pub fn thread_inbox_steer(
        &self,
        thread_id: &ThreadId,
        inbox_id: &MessageId,
        timeout: Option<Duration>,
    ) -> Result<ThreadInboxSteerResult, ClientError> {
        self.call(
            "v0.thread.inbox.steer",
            &ThreadInboxSteerParams {
                thread_id: thread_id.clone(),
                inbox_id: inbox_id.clone(),
            },
            timeout,
        )
    }

    /// `v0.thread.inbox.queue`.
    pub fn thread_inbox_queue(
        &self,
        thread_id: &ThreadId,
        inbox_id: &MessageId,
        timeout: Option<Duration>,
    ) -> Result<ThreadInboxQueueResult, ClientError> {
        self.call(
            "v0.thread.inbox.queue",
            &ThreadInboxQueueParams {
                thread_id: thread_id.clone(),
                inbox_id: inbox_id.clone(),
            },
            timeout,
        )
    }

    /// `v0.thread.subscribe` returning a buffered subscription stream.
    pub fn thread_subscribe(
        &self,
        thread_id: &ThreadId,
        timeout: Option<Duration>,
    ) -> Result<Subscription, ClientError> {
        let result: ThreadSubscribeResult = self.call(
            "v0.thread.subscribe",
            &ThreadSubscribeParams {
                thread_id: thread_id.clone(),
            },
            timeout,
        )?;
        Ok(self.attach_subscription(result))
    }

    fn attach_subscription(&self, result: ThreadSubscribeResult) -> Subscription {
        let buffer = SubscriptionBuffer::new();
        let unclaimed = {
            let mut notify = self
                .state
                .notify
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let pending = notify
                .unclaimed
                .remove(&result.subscription_id)
                .unwrap_or_default();
            for event in pending {
                buffer.push(event);
            }
            notify
                .subscriptions
                .insert(result.subscription_id.clone(), Arc::clone(&buffer));
            notify.unclaimed.values().map(Vec::len).sum::<usize>()
        };
        let _ = unclaimed;
        Subscription {
            state: Arc::clone(&self.state),
            subscription_id: result.subscription_id,
            thread_id: result.thread_id,
            buffer,
        }
    }

    /// `v0.thread.unsubscribe`.
    pub fn thread_unsubscribe(
        &self,
        thread_id: &ThreadId,
        timeout: Option<Duration>,
    ) -> Result<ThreadUnsubscribeResult, ClientError> {
        self.call(
            "v0.thread.unsubscribe",
            &ThreadUnsubscribeParams {
                thread_id: thread_id.clone(),
            },
            timeout,
        )
    }

    /// `v0.scheduler.metrics`.
    pub fn scheduler_metrics(
        &self,
        timeout: Option<Duration>,
    ) -> Result<SchedulerMetricsResult, ClientError> {
        self.call("v0.scheduler.metrics", &SchedulerMetricsParams {}, timeout)
    }

    /// Raw helper that builds a `thread.send` user text request.
    pub fn send_text(
        &self,
        thread_id: &ThreadId,
        text: impl Into<String>,
        delivery: Option<Delivery>,
        wake: Option<bool>,
        dedup_key: Option<String>,
        timeout: Option<Duration>,
    ) -> Result<ThreadSendResult, ClientError> {
        let content = vec![agos_domain::ContentBlock::text(
            text.into(),
            agos_domain::Provenance::User,
        )];
        self.thread_send(
            &ThreadSendParams {
                thread_id: thread_id.clone(),
                content,
                delivery,
                wake,
                dedup_key,
                metadata: None,
            },
            timeout,
        )
    }

    /// Raw JSON value helper for protocol error tests.
    pub fn raw_request(
        &self,
        method: &str,
        params: Value,
        timeout: Option<Duration>,
    ) -> Result<Value, ClientError> {
        self.request(method, Some(params), timeout)
    }
}

fn reader_loop(stream: UnixStream, state: Arc<ClientState>) {
    let mut reader = BufReader::new(stream);
    let mut line = Vec::new();
    loop {
        line.clear();
        match reader.read_until(b'\n', &mut line) {
            Ok(0) => break,
            Ok(_) => {
                if line.last() == Some(&b'\n') {
                    line.pop();
                }
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                if line.iter().all(u8::is_ascii_whitespace) {
                    continue;
                }
                let Ok(text) = std::str::from_utf8(&line) else {
                    continue;
                };
                match parse_line(text) {
                    Ok(message) => state.dispatch_message(message),
                    Err(_) => continue,
                }
            }
            Err(_) => break,
        }
    }
    state.fail_all();
}

/// Buffered volatile thread subscription.
pub struct Subscription {
    state: Arc<ClientState>,
    subscription_id: SubscriptionId,
    thread_id: ThreadId,
    buffer: Arc<SubscriptionBuffer>,
}

impl Subscription {
    /// Assigned subscription identifier.
    pub fn subscription_id(&self) -> &SubscriptionId {
        &self.subscription_id
    }

    /// Subscribed thread identifier.
    pub fn thread_id(&self) -> &ThreadId {
        &self.thread_id
    }

    /// Drain all currently buffered events.
    pub fn drain(&self) -> Vec<ThreadEventNotification> {
        self.buffer.drain()
    }

    /// Number of events currently buffered without draining.
    pub fn pending_len(&self) -> usize {
        self.buffer
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .events
            .len()
    }

    /// Wait for the next event with optional timeout.
    pub fn next_event(&self, timeout: Option<Duration>) -> Option<ThreadEventNotification> {
        self.buffer.pop_wait(timeout)
    }

    /// Fetch an authoritative `thread.get` snapshot and reconcile buffered events.
    pub fn snapshot_and_reconcile(
        &self,
        timeout: Option<Duration>,
    ) -> Result<crate::reconcile::ReconcileResult, ClientError> {
        let snapshot = Client {
            state: Arc::clone(&self.state),
            owned: false,
        }
        .thread_get(
            &ThreadGetParams {
                thread_id: self.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            timeout,
        )?;
        let buffered = self.drain();
        Ok(crate::reconcile::reconcile_snapshot(&snapshot, &buffered))
    }

    /// Unsubscribe and remove the local buffer.
    pub fn unsubscribe(
        self,
        timeout: Option<Duration>,
    ) -> Result<ThreadUnsubscribeResult, ClientError> {
        {
            let mut notify = self
                .state
                .notify
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            notify.subscriptions.remove(&self.subscription_id);
        }
        let client = Client {
            state: Arc::clone(&self.state),
            owned: false,
        };
        client.thread_unsubscribe(&self.thread_id, timeout)
    }
}

/// Internal helper JSON used by CLI status output.
pub fn empty_object() -> Value {
    json!({})
}
