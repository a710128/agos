//! UDS NDJSON server, connection lifecycle, and v0 JSON-RPC routing.
//!
//! Spec: docs/architecture/protocol.md

use crate::composition::{Composition, ServerBuilder, ServerError};
use crate::config::ServerConfig;
use crate::hub::{EventHub, HubSubscriber, Outbound};
use agos_domain::{ContentBlock, HistoryQuery, InboxItem, ItemType, ThreadId, Timestamp};
use agos_kernel::{Kernel, KernelError, ThreadInfo as KernelThreadInfo, ThreadVisibility};
use agos_protocol::{
    BotCreateParams, BotCreateResult, BotDeleteParams, BotDeleteResult, BotGetParams, BotGetResult,
    BotInfo, ForkPriority, JobMetricsDto, MAX_LINE_BYTES, MethodCall, MethodParams,
    PoolSlotUsageDto, PriorityCountDto, ProtocolError, QueueMetricsDto, RequestId, RpcError,
    RpcMessage, RpcResponse, SchedulerMetricsParams, SchedulerMetricsResult, SlotMetricsDto,
    SlotUsageDto, ThreadBackgroundParams, ThreadBackgroundResult, ThreadCreateParams,
    ThreadCreateResult, ThreadDeleteParams, ThreadDeleteResult, ThreadEventNotification,
    ThreadForkParams, ThreadForkResult, ThreadGetParams, ThreadGetResult, ThreadInboxCancelParams,
    ThreadInboxCancelResult, ThreadInboxParams, ThreadInboxQueueParams, ThreadInboxQueueResult,
    ThreadInboxResult, ThreadInboxSteerParams, ThreadInboxSteerResult, ThreadInfo,
    ThreadInterruptParams, ThreadInterruptResult, ThreadMetricsDto, ThreadSendParams,
    ThreadSendResult, ThreadSubscribeParams, ThreadSubscribeResult, ThreadTerminateParams,
    ThreadTerminateResult, ThreadUnsubscribeParams, ThreadUnsubscribeResult, WaitMetricsDto,
};
use agos_scheduler::SchedulerMetrics;
use agos_thread::{ForkOptions, HintSpec, PriorityPolicy};
use agos_tools::ToolRuntime;
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;

struct Connection {
    alive: AtomicBool,
    shutdown_stream: UnixStream,
}

impl Connection {
    fn close(&self) {
        if self.alive.swap(false, Ordering::SeqCst) {
            let _ = self.shutdown_stream.shutdown(std::net::Shutdown::Both);
        }
    }
}

struct RuntimeState {
    comp: Arc<Composition>,
    hub: Arc<EventHub>,
    connections: Mutex<BTreeMap<u64, Arc<Connection>>>,
    next_connection: AtomicU64,
    shutting_down: AtomicBool,
}

impl RuntimeState {
    fn close_connection(&self, connection_id: u64) {
        let connection = self
            .connections
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&connection_id)
            .cloned();
        if let Some(connection) = connection {
            connection.close();
        }
    }

    fn connection_count(&self) -> usize {
        self.connections
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    fn close_all_connections(&self) {
        let connections: Vec<Arc<Connection>> = self
            .connections
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        for connection in connections {
            connection.close();
        }
    }
}

/// Running UDS product server.
pub struct Server {
    state: Arc<RuntimeState>,
    socket_path: PathBuf,
    lock_file: Mutex<Option<File>>,
    accept_thread: Mutex<Option<JoinHandle<()>>>,
    socket_removed: AtomicBool,
    stopped: AtomicBool,
}

impl ServerBuilder {
    /// Assemble the composition, bind the UDS socket, and start accepting.
    pub fn start(self) -> Result<Server, ServerError> {
        crate::composition::ensure_home_layout(&self.config.home)?;
        let lock_file = acquire_lock(&self.config)?;
        let composition = self.build()?;
        Server::start_composition_locked(composition, Some(lock_file))
    }
}

fn acquire_lock(config: &ServerConfig) -> Result<File, ServerError> {
    let lock_path = config.run_dir().join("server.lock");
    let lock_file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&lock_path)
        .map_err(|error| ServerError::Io(format!("open lock {}: {error}", lock_path.display())))?;
    let _ = std::fs::set_permissions(&lock_path, std::fs::Permissions::from_mode(0o600));
    match lock_file.try_lock() {
        Ok(()) => Ok(lock_file),
        Err(TryLockError::WouldBlock) => Err(ServerError::Server(
            "another agos-server instance owns this home".to_owned(),
        )),
        Err(TryLockError::Error(error)) => Err(ServerError::Io(format!("lock server: {error}"))),
    }
}

impl Server {
    /// Construct config-driven drivers and start the server.
    pub fn start(config: ServerConfig) -> Result<Server, ServerError> {
        ServerBuilder::new(config).start()
    }

    /// Start from an already assembled composition.
    pub fn start_composition(comp: Composition) -> Result<Server, ServerError> {
        crate::composition::ensure_home_layout(&comp.config.home)?;
        let lock_file = acquire_lock(&comp.config)?;
        Server::start_composition_locked(comp, Some(lock_file))
    }

    fn start_composition_locked(
        comp: Composition,
        lock_file: Option<File>,
    ) -> Result<Server, ServerError> {
        let comp = Arc::new(comp);
        let socket_path = comp.config.socket_path();
        if let Some(parent) = socket_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|error| {
                ServerError::Io(format!("create socket dir {}: {error}", parent.display()))
            })?;
            let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
        }
        if socket_path.exists() {
            let meta = std::fs::symlink_metadata(&socket_path).map_err(|error| {
                ServerError::Io(format!("stat socket {}: {error}", socket_path.display()))
            })?;
            if meta.is_dir() {
                return Err(ServerError::Server(format!(
                    "socket path {} is a directory",
                    socket_path.display()
                )));
            }
            std::fs::remove_file(&socket_path).map_err(|error| {
                ServerError::Io(format!(
                    "remove stale socket {}: {error}",
                    socket_path.display()
                ))
            })?;
        }
        let listener = UnixListener::bind(&socket_path)
            .map_err(|error| ServerError::Io(format!("bind {}: {error}", socket_path.display())))?;
        let _ = std::fs::set_permissions(
            &socket_path,
            std::fs::Permissions::from_mode(comp.config.socket.mode),
        );
        listener
            .set_nonblocking(true)
            .map_err(|error| ServerError::Io(format!("set nonblocking: {error}")))?;
        let state = Arc::new(RuntimeState {
            comp,
            hub: Arc::new(EventHub::new()),
            connections: Mutex::new(BTreeMap::new()),
            next_connection: AtomicU64::new(1),
            shutting_down: AtomicBool::new(false),
        });
        let accept_state = Arc::clone(&state);
        let accept_thread = std::thread::Builder::new()
            .name("agos-server-accept".to_owned())
            .spawn(move || accept_loop(listener, accept_state))
            .map_err(|error| ServerError::Io(format!("spawn accept thread: {error}")))?;
        Ok(Server {
            state,
            socket_path,
            lock_file: Mutex::new(lock_file),
            accept_thread: Mutex::new(Some(accept_thread)),
            socket_removed: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
        })
    }

    /// Bound socket path.
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Assembled kernel accessor for in-process diagnostics/tests.
    pub fn kernel(&self) -> &Arc<Kernel> {
        &self.state.comp.kernel
    }

    /// Tools runtime accessor for in-process diagnostics/tests.
    pub fn tools(&self) -> &Arc<ToolRuntime> {
        &self.state.comp.tools
    }

    /// Optional memory subsystem diagnostics.
    pub fn memory_diagnostics(&self) -> Option<Vec<String>> {
        self.state
            .comp
            .memory
            .as_ref()
            .map(|memory| memory.diagnostics())
    }

    /// Graceful idempotent shutdown.
    pub fn shutdown(&self) -> Result<(), ServerError> {
        if self.stopped.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        self.state.shutting_down.store(true, Ordering::SeqCst);
        let join = self
            .accept_thread
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(handle) = join {
            let _ = handle.join();
        }
        self.state.close_all_connections();
        let deadline = std::time::Instant::now()
            + Duration::from_millis(self.state.comp.config.server.shutdown_timeout_ms);
        while self.state.connection_count() > 0 && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        let mut first_error = None;
        if let Err(error) = self.state.comp.kernel.shutdown() {
            first_error = Some(ServerError::Kernel(error.to_string()));
        }
        if !self.socket_removed.swap(true, Ordering::SeqCst) {
            let _ = std::fs::remove_file(&self.socket_path);
        }
        let _ = self
            .lock_file
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

fn accept_loop(listener: UnixListener, state: Arc<RuntimeState>) {
    loop {
        if state.shutting_down.load(Ordering::SeqCst) {
            break;
        }
        match listener.accept() {
            Ok((stream, _)) => {
                if state.shutting_down.load(Ordering::SeqCst) {
                    let _ = stream.shutdown(std::net::Shutdown::Both);
                    continue;
                }
                if let Some(limit) = state.comp.config.server.max_connections
                    && state.connection_count() >= limit
                {
                    let _ = stream.shutdown(std::net::Shutdown::Both);
                    continue;
                }
                let _ = stream.set_nonblocking(false);
                let _ = stream.set_read_timeout(None);
                let state_for_conn = Arc::clone(&state);
                let spawned = std::thread::Builder::new()
                    .name("agos-server-conn".to_owned())
                    .spawn(move || {
                        let _ = handle_connection(stream, state_for_conn);
                    });
                if spawned.is_err() {
                    continue;
                }
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(2));
            }
            Err(_) => {
                if state.shutting_down.load(Ordering::SeqCst) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(2));
            }
        }
    }
}

fn handle_connection(stream: UnixStream, state: Arc<RuntimeState>) -> io::Result<()> {
    let connection_id = state.next_connection.fetch_add(1, Ordering::SeqCst);
    let write_stream = stream.try_clone()?;
    let shutdown_stream = stream.try_clone()?;
    let read_stream = stream;
    let (sender, receiver) =
        sync_channel::<Outbound>(state.comp.config.server.outbound_queue_capacity);
    let connection = Arc::new(Connection {
        alive: AtomicBool::new(true),
        shutdown_stream,
    });
    state
        .connections
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(connection_id, Arc::clone(&connection));
    let writer = std::thread::Builder::new()
        .name("agos-server-writer".to_owned())
        .spawn(move || writer_loop(write_stream, receiver));
    let result = serve_reader(
        read_stream,
        Arc::clone(&state),
        connection_id,
        sender,
        Arc::clone(&connection),
    );
    connection.close();
    // Cleanup subscriptions and unsubscribe from kernel streams.
    let removed = state.hub.remove_connection(connection_id);
    for (thread_id, subscription_id) in removed {
        let _ = state
            .comp
            .kernel
            .unsubscribe_thread(&thread_id, &subscription_id);
    }
    drop(connection);
    if let Ok(handle) = writer {
        let _ = handle.join();
    }
    state
        .connections
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(&connection_id);
    result
}

fn writer_loop(mut stream: UnixStream, receiver: std::sync::mpsc::Receiver<Outbound>) {
    while let Ok(item) = receiver.recv() {
        let lines: Vec<String> = match item {
            Outbound::Response(response) => {
                let id = response.id.clone();
                match RpcMessage::Response(response).to_line() {
                    Ok(line) => vec![line],
                    Err(error) => {
                        let error_response = RpcResponse::from_error(id, error.to_rpc_error());
                        match RpcMessage::Response(error_response).to_line() {
                            Ok(line) => vec![line],
                            Err(_) => {
                                let _ = stream.shutdown(std::net::Shutdown::Both);
                                return;
                            }
                        }
                    }
                }
            }
            Outbound::Events {
                subscription_id,
                thread_id,
                events,
            } => {
                let mut lines = Vec::with_capacity(events.len());
                let mut failed = false;
                for event in events {
                    let mut wrapper = match ThreadEventNotification::from_domain_event(
                        subscription_id.clone(),
                        thread_id.clone(),
                        &event,
                    ) {
                        Ok(wrapper) => wrapper,
                        Err(_) => {
                            failed = true;
                            break;
                        }
                    };
                    strip_internal_event_fields(&mut wrapper.event);
                    let notification = match wrapper.to_notification() {
                        Ok(notification) => notification,
                        Err(_) => {
                            failed = true;
                            break;
                        }
                    };
                    match RpcMessage::Notification(notification).to_line() {
                        Ok(line) => lines.push(line),
                        Err(_) => {
                            failed = true;
                            break;
                        }
                    }
                }
                if failed {
                    let _ = stream.shutdown(std::net::Shutdown::Both);
                    return;
                }
                lines
            }
        };
        for line in lines {
            if stream.write_all(line.as_bytes()).is_err() || stream.flush().is_err() {
                let _ = stream.shutdown(std::net::Shutdown::Both);
                return;
            }
        }
    }
    let _ = stream.shutdown(std::net::Shutdown::Both);
}

struct RpcHandler {
    state: Arc<RuntimeState>,
    connection_id: u64,
    sender: SyncSender<Outbound>,
}

fn serve_reader(
    stream: UnixStream,
    state: Arc<RuntimeState>,
    connection_id: u64,
    sender: SyncSender<Outbound>,
    connection: Arc<Connection>,
) -> io::Result<()> {
    let mut reader = BufReader::new(stream);
    loop {
        if !connection.alive.load(Ordering::SeqCst) {
            break;
        }
        let line = match read_bounded_line(&mut reader)? {
            None => break,
            Some(Err(error)) => {
                send_response(
                    &sender,
                    &connection,
                    RpcResponse::from_error(RequestId::Null, error.to_rpc_error()),
                );
                continue;
            }
            Some(Ok(line)) => line,
        };
        let text = match std::str::from_utf8(&line) {
            Ok(text) => text,
            Err(_) => {
                send_response(
                    &sender,
                    &connection,
                    RpcResponse::from_error(
                        RequestId::Null,
                        ProtocolError::InvalidUtf8.to_rpc_error(),
                    ),
                );
                continue;
            }
        };
        if text.trim().is_empty() {
            continue;
        }
        let message = match RpcMessage::parse_line(text) {
            Ok(message) => message,
            Err(error) => {
                send_response(
                    &sender,
                    &connection,
                    RpcResponse::from_error(RequestId::Null, error.to_rpc_error()),
                );
                continue;
            }
        };
        match message {
            RpcMessage::Request(request) => {
                let id = request.id.clone();
                let handler = RpcHandler {
                    state: Arc::clone(&state),
                    connection_id,
                    sender: sender.clone(),
                };
                let response = match MethodCall::from_request(&request) {
                    Ok(call) => match handler.dispatch(call) {
                        Ok(value) => RpcResponse::from_result(id, value),
                        Err(error) => RpcResponse::from_error(id, error),
                    },
                    Err(error) => RpcResponse::from_error(id, error),
                };
                send_response(&sender, &connection, response);
            }
            RpcMessage::Notification(_) | RpcMessage::Response(_) => {}
        }
    }
    Ok(())
}

fn send_response(sender: &SyncSender<Outbound>, connection: &Connection, response: RpcResponse) {
    if sender.try_send(Outbound::Response(response)).is_err() {
        connection.close();
    }
}

fn read_bounded_line<R: BufRead>(
    reader: &mut R,
) -> io::Result<Option<Result<Vec<u8>, ProtocolError>>> {
    let mut line: Vec<u8> = Vec::new();
    let mut too_long = false;
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            if too_long {
                return Ok(Some(Err(ProtocolError::LineTooLong {
                    limit: MAX_LINE_BYTES,
                })));
            }
            if line.is_empty() {
                return Ok(None);
            }
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            if line.iter().all(u8::is_ascii_whitespace) {
                return Ok(None);
            }
            return Ok(Some(Ok(line)));
        }
        let newline = available.iter().position(|byte| *byte == b'\n');
        let take = newline.unwrap_or(available.len());
        if !too_long {
            if line.len().saturating_add(take) > MAX_LINE_BYTES {
                too_long = true;
                line.clear();
            } else {
                line.extend_from_slice(&available[..take]);
            }
        }
        let consumed = if newline.is_some() { take + 1 } else { take };
        reader.consume(consumed);
        if newline.is_some() {
            if too_long {
                return Ok(Some(Err(ProtocolError::LineTooLong {
                    limit: MAX_LINE_BYTES,
                })));
            }
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            if line.iter().all(u8::is_ascii_whitespace) {
                line.clear();
                continue;
            }
            return Ok(Some(Ok(line)));
        }
    }
}

fn ok_value<T: Serialize>(value: &T) -> Result<Value, RpcError> {
    serde_json::to_value(value).map_err(|error| RpcError::internal(error.to_string()))
}

fn map_kernel_error(error: KernelError) -> RpcError {
    match error {
        KernelError::NotFound => RpcError::not_found("not found"),
        KernelError::Conflict(message) => RpcError::conflict(message),
        KernelError::Invalid(message) => RpcError::invalid_params(message),
        KernelError::ShuttingDown => RpcError::conflict("server is shutting down"),
        KernelError::NotRecovered => RpcError::internal("server recovery is not complete"),
        KernelError::QuotaExceeded => RpcError::quota_exceeded("scheduling queue quota exceeded"),
        KernelError::Scheduler(message) if message.to_ascii_lowercase().contains("quota") => {
            RpcError::quota_exceeded(message)
        }
        other => RpcError::internal(other.to_string()),
    }
}

impl RpcHandler {
    fn kernel(&self) -> &Arc<Kernel> {
        &self.state.comp.kernel
    }

    fn public_thread(&self, thread_id: &ThreadId) -> Result<KernelThreadInfo, RpcError> {
        let info = self
            .kernel()
            .get_thread(thread_id)
            .map_err(map_kernel_error)?;
        if info.visibility == ThreadVisibility::Internal {
            return Err(RpcError::not_found("thread not found"));
        }
        Ok(info)
    }

    fn thread_info(&self, info: &KernelThreadInfo) -> ThreadInfo {
        ThreadInfo {
            thread_id: info.thread_id.clone(),
            bot_id: info.bot_id.clone(),
            parent_thread_id: info.parent_thread_id.clone(),
            title: info.title.clone(),
            priority: info.priority,
        }
    }

    fn dispatch(&self, call: MethodCall) -> Result<Value, RpcError> {
        if self.state.shutting_down.load(Ordering::SeqCst) {
            return Err(RpcError::conflict("server is shutting down"));
        }
        match call.params {
            MethodParams::BotCreate(params) => self.bot_create(params),
            MethodParams::BotGet(params) => self.bot_get(params),
            MethodParams::BotDelete(params) => self.bot_delete(params),
            MethodParams::ThreadCreate(params) => self.thread_create(params),
            MethodParams::ThreadGet(params) => self.thread_get(params),
            MethodParams::ThreadSend(params) => self.thread_send(params),
            MethodParams::ThreadTerminate(params) => self.thread_terminate(params),
            MethodParams::ThreadDelete(params) => self.thread_delete(params),
            MethodParams::ThreadInterrupt(params) => self.thread_interrupt(params),
            MethodParams::ThreadBackground(params) => self.thread_background(params),
            MethodParams::ThreadFork(params) => self.thread_fork(params),
            MethodParams::ThreadInbox(params) => self.thread_inbox(params),
            MethodParams::ThreadInboxCancel(params) => self.thread_inbox_cancel(params),
            MethodParams::ThreadInboxSteer(params) => self.thread_inbox_steer(params),
            MethodParams::ThreadInboxQueue(params) => self.thread_inbox_queue(params),
            MethodParams::ThreadSubscribe(params) => self.thread_subscribe(params),
            MethodParams::ThreadUnsubscribe(params) => self.thread_unsubscribe(params),
            MethodParams::SchedulerMetrics(params) => self.scheduler_metrics(params),
        }
    }

    fn bot_info(&self, record: agos_bot::BotRecord) -> BotInfo {
        BotInfo {
            bot_id: record.bot_id,
            name: record.name,
            priority: record.priority,
        }
    }

    fn bot_create(&self, params: BotCreateParams) -> Result<Value, RpcError> {
        let bot_id = self
            .kernel()
            .create_bot(params.name, params.priority)
            .map_err(map_kernel_error)?;
        let record = self.kernel().get_bot(&bot_id).map_err(map_kernel_error)?;
        ok_value(&BotCreateResult {
            bot: self.bot_info(record),
        })
    }

    fn bot_get(&self, params: BotGetParams) -> Result<Value, RpcError> {
        let record = self
            .kernel()
            .get_bot(&params.bot_id)
            .map_err(map_kernel_error)?;
        ok_value(&BotGetResult {
            bot: self.bot_info(record),
        })
    }

    fn bot_delete(&self, params: BotDeleteParams) -> Result<Value, RpcError> {
        self.kernel()
            .delete_bot(&params.bot_id, None)
            .map_err(map_kernel_error)?;
        ok_value(&BotDeleteResult {})
    }

    fn thread_create(&self, params: ThreadCreateParams) -> Result<Value, RpcError> {
        let thread_id = self
            .kernel()
            .create_thread(&params.bot_id, params.title, params.priority)
            .map_err(map_kernel_error)?;
        let info = self.public_thread(&thread_id)?;
        ok_value(&ThreadCreateResult {
            thread: self.thread_info(&info),
        })
    }

    fn thread_get(&self, params: ThreadGetParams) -> Result<Value, RpcError> {
        let info = self.public_thread(&params.thread_id)?;
        let query = HistoryQuery {
            after_message_id: params.after_message_id,
            limit: params.limit,
            ..HistoryQuery::default()
        };
        let page = self
            .kernel()
            .history(&params.thread_id, query)
            .map_err(map_kernel_error)?;
        ok_value(&ThreadGetResult {
            thread: self.thread_info(&info),
            messages: page.messages,
        })
    }

    fn thread_send(&self, params: ThreadSendParams) -> Result<Value, RpcError> {
        if params.has_special_block() {
            return Err(RpcError::invalid_params(
                "v0.thread.send content must not contain special blocks",
            ));
        }
        self.public_thread(&params.thread_id)?;
        let dedup_key = params.resolved_dedup_key().to_owned();
        if !dedup_key.is_empty()
            && let Some(thread) = self.kernel().thread_handle(&params.thread_id)
            && let Some(existing) = thread.dedup_message_id(&dedup_key)
        {
            return ok_value(&ThreadSendResult {
                message_id: existing,
            });
        }
        let item_id = self.kernel().ids().next_message_id();
        let delivery = params.resolved_delivery();
        let wake = params.resolved_wake();
        let source = params.resolved_source();
        let content: Vec<ContentBlock> = params.content;
        let metadata = params.metadata;
        let item = InboxItem::from_parts(
            item_id,
            ItemType::User,
            delivery,
            wake,
            source,
            content,
            dedup_key,
            metadata,
            Timestamp::from_unix_millis(self.state.comp.clock.now_ms()),
        );
        let stored = self
            .kernel()
            .send(&params.thread_id, item)
            .map_err(map_kernel_error)?;
        ok_value(&ThreadSendResult {
            message_id: stored.id,
        })
    }

    fn thread_terminate(&self, params: ThreadTerminateParams) -> Result<Value, RpcError> {
        match self.kernel().get_thread(&params.thread_id) {
            Ok(info) if info.visibility == ThreadVisibility::Internal => {
                return Err(RpcError::not_found("thread not found"));
            }
            Ok(_) | Err(KernelError::NotFound) => {}
            Err(error) => return Err(map_kernel_error(error)),
        }
        self.kernel()
            .terminate_thread(&params.thread_id, params.reason)
            .map_err(map_kernel_error)?;
        ok_value(&ThreadTerminateResult {})
    }

    fn thread_delete(&self, params: ThreadDeleteParams) -> Result<Value, RpcError> {
        match self.kernel().get_thread(&params.thread_id) {
            Ok(info) if info.visibility == ThreadVisibility::Internal => {
                return Err(RpcError::not_found("thread not found"));
            }
            Ok(_) | Err(KernelError::NotFound) => {}
            Err(error) => return Err(map_kernel_error(error)),
        }
        self.kernel()
            .delete_thread(&params.thread_id, params.reason)
            .map_err(map_kernel_error)?;
        ok_value(&ThreadDeleteResult {})
    }

    fn thread_interrupt(&self, params: ThreadInterruptParams) -> Result<Value, RpcError> {
        self.public_thread(&params.thread_id)?;
        self.kernel()
            .interrupt(&params.thread_id, params.reason)
            .map_err(map_kernel_error)?;
        ok_value(&ThreadInterruptResult {})
    }

    fn thread_background(&self, params: ThreadBackgroundParams) -> Result<Value, RpcError> {
        self.public_thread(&params.thread_id)?;
        let backgrounded = self
            .kernel()
            .background(&params.thread_id)
            .map_err(map_kernel_error)?;
        ok_value(&ThreadBackgroundResult { backgrounded })
    }

    fn thread_fork(&self, params: ThreadForkParams) -> Result<Value, RpcError> {
        let source = self.public_thread(&params.thread_id)?;
        let mapping = params.mapping(source.priority);
        let priority = match mapping.priority {
            ForkPriority::EqualSource => PriorityPolicy::EqualSource,
            ForkPriority::Fixed(value) => PriorityPolicy::Fixed(value),
        };
        let hint = mapping.hint.map(|hint| HintSpec::new(hint.title));
        let options = ForkOptions {
            origin: agos_domain::ThreadOrigin::User,
            priority,
            hint,
            ..ForkOptions::default()
        };
        let thread_id = self
            .kernel()
            .fork_thread(params.thread_id, options)
            .map_err(map_kernel_error)?;
        let info = self.public_thread(&thread_id)?;
        ok_value(&ThreadForkResult {
            thread: self.thread_info(&info),
        })
    }

    fn thread_inbox(&self, params: ThreadInboxParams) -> Result<Value, RpcError> {
        self.public_thread(&params.thread_id)?;
        let items = self
            .kernel()
            .inbox(&params.thread_id)
            .map_err(map_kernel_error)?;
        ok_value(&ThreadInboxResult { items })
    }

    fn thread_inbox_cancel(&self, params: ThreadInboxCancelParams) -> Result<Value, RpcError> {
        self.public_thread(&params.thread_id)?;
        self.kernel()
            .cancel_inbox(&params.thread_id, &params.inbox_id)
            .map_err(map_kernel_error)?;
        ok_value(&ThreadInboxCancelResult {})
    }

    fn thread_inbox_steer(&self, params: ThreadInboxSteerParams) -> Result<Value, RpcError> {
        self.public_thread(&params.thread_id)?;
        self.kernel()
            .steer_inbox(&params.thread_id, &params.inbox_id)
            .map_err(map_kernel_error)?;
        ok_value(&ThreadInboxSteerResult {})
    }

    fn thread_inbox_queue(&self, params: ThreadInboxQueueParams) -> Result<Value, RpcError> {
        self.public_thread(&params.thread_id)?;
        self.kernel()
            .queue_inbox(&params.thread_id, &params.inbox_id)
            .map_err(map_kernel_error)?;
        ok_value(&ThreadInboxQueueResult {})
    }

    fn thread_subscribe(&self, params: ThreadSubscribeParams) -> Result<Value, RpcError> {
        self.public_thread(&params.thread_id)?;
        if self
            .state
            .hub
            .has_subscription(self.connection_id, &params.thread_id)
        {
            return Err(RpcError::conflict("already subscribed to thread"));
        }
        let subscriber = Arc::new(HubSubscriber::new(
            Arc::clone(&self.state.hub),
            self.connection_id,
            params.thread_id.clone(),
        ));
        let subscription_id = self
            .kernel()
            .subscribe_thread(&params.thread_id, subscriber)
            .map_err(map_kernel_error)?;
        let state_weak = Arc::downgrade(&self.state);
        let connection_id = self.connection_id;
        let closer = Arc::new(move || {
            if let Some(state) = state_weak.upgrade() {
                state.close_connection(connection_id);
            }
        });
        if !self.state.hub.register(
            self.connection_id,
            params.thread_id.clone(),
            subscription_id.clone(),
            self.sender.clone(),
            closer,
        ) {
            let _ = self
                .kernel()
                .unsubscribe_thread(&params.thread_id, &subscription_id);
            return Err(RpcError::conflict("already subscribed to thread"));
        }
        ok_value(&ThreadSubscribeResult {
            subscription_id,
            thread_id: params.thread_id,
        })
    }

    fn thread_unsubscribe(&self, params: ThreadUnsubscribeParams) -> Result<Value, RpcError> {
        self.public_thread(&params.thread_id)?;
        if let Some(subscription_id) = self
            .state
            .hub
            .remove_subscription(self.connection_id, &params.thread_id)
        {
            let _ = self
                .kernel()
                .unsubscribe_thread(&params.thread_id, &subscription_id);
        }
        ok_value(&ThreadUnsubscribeResult {})
    }

    fn scheduler_metrics(&self, _params: SchedulerMetricsParams) -> Result<Value, RpcError> {
        let metrics = self
            .kernel()
            .scheduler_metrics()
            .map_err(map_kernel_error)?;
        ok_value(&map_metrics(metrics))
    }
}

fn map_metrics(metrics: SchedulerMetrics) -> SchedulerMetricsResult {
    SchedulerMetricsResult {
        queues: QueueMetricsDto {
            ready: metrics.queues.ready,
            queued_for_slot: metrics.queues.queued_for_slot,
            retry_wait: metrics.queues.retry_wait,
            waiting_child: metrics.queues.waiting_child,
            by_priority: metrics
                .queues
                .by_priority
                .into_iter()
                .map(|entry| PriorityCountDto {
                    priority: entry.priority,
                    count: entry.count,
                })
                .collect(),
        },
        slots: SlotMetricsDto {
            global: SlotUsageDto {
                used: metrics.slots.global.used,
                limit: metrics.slots.global.limit,
            },
            pools: metrics
                .slots
                .pools
                .into_iter()
                .map(|pool| PoolSlotUsageDto {
                    driver: pool.driver,
                    model: pool.model,
                    used: pool.used,
                    limit: pool.limit,
                })
                .collect(),
        },
        threads: ThreadMetricsDto {
            running_model: metrics.threads.running_model,
            running_tools: metrics.threads.running_tools,
            waiting_child: metrics.threads.waiting_child,
            blocked: metrics.threads.blocked,
            internal: metrics.threads.internal,
            ephemeral: metrics.threads.ephemeral,
        },
        jobs: JobMetricsDto {
            running: metrics.jobs.running,
            backgrounded: metrics.jobs.backgrounded,
        },
        wait_ms: WaitMetricsDto {
            total: metrics.wait_ms.total,
            max: metrics.wait_ms.max,
            current_max: metrics.wait_ms.current_max,
        },
        cancel_count: metrics.cancel_count,
        interrupt_count: metrics.interrupt_count,
        retry_count: metrics.retry_count,
        admission_rejected: metrics.admission_rejected,
    }
}
fn strip_internal_event_fields(event: &mut serde_json::Value) {
    if event.get("kind").and_then(serde_json::Value::as_str) == Some("thread.created")
        && let Some(payload) = event
            .get_mut("payload")
            .and_then(serde_json::Value::as_object_mut)
    {
        payload.remove("created_by_plugin");
    }
}

#[cfg(test)]
mod tests {
    use super::strip_internal_event_fields;
    use serde_json::json;

    #[test]
    fn strip_internal_event_fields_removes_created_by_plugin_only_on_thread_created() {
        let mut created = json!({
            "kind": "thread.created",
            "payload": {"title": "x", "created_by_plugin": "probe"}
        });
        strip_internal_event_fields(&mut created);
        assert!(created["payload"].get("created_by_plugin").is_none());
        assert_eq!(created["payload"]["title"], json!("x"));
        let mut other = json!({
            "kind": "message.appended",
            "payload": {"created_by_plugin": "probe"}
        });
        strip_internal_event_fields(&mut other);
        assert_eq!(other["payload"]["created_by_plugin"], json!("probe"));
    }
}
