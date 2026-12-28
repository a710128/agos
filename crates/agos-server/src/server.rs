//! Server lifecycle, UDP-free std-thread runtime, UDS connection handling, and
//! v0 JSON-RPC dispatch.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/protocol.md

use crate::config::ServerConfig;
use crate::errors::{internal_error, invalid_params, map_kernel_error, not_found};
use crate::hub::{EventHub, SubscribeError};
use crate::id::{SharedIdGenerator, SystemIdGenerator};
use crate::logging::Logger;
use crate::outbound::{WriterMessage, WriterSender};
use agos_domain::{BotId, IdGenerator, MessageId, MessageSource, Provenance, ThreadId, Timestamp};
use agos_kernel::{
    Clock, Kernel, KernelConfig, SendMessageRequest, SystemClock, TurnEventListener, WakeOutcome,
};
use agos_model::MockDriver;
use agos_protocol::{
    BotCreateParams, BotCreateResult, BotDto, BotGetParams, BotGetResult, CodecError,
    INTERNAL_ERROR, INVALID_REQUEST, JsonRpcResponse, METHOD_BOT_CREATE, METHOD_BOT_GET,
    METHOD_NOT_FOUND, METHOD_THREAD_CREATE, METHOD_THREAD_GET, METHOD_THREAD_SEND,
    METHOD_THREAD_SUBSCRIBE, METHOD_THREAD_UNSUBSCRIBE, PARSE_ERROR, RequestId, RpcError,
    ThreadCreateParams, ThreadCreateResult, ThreadDto, ThreadGetParams, ThreadGetResult,
    ThreadSendParams, ThreadSendResult, ThreadSubscribeParams, ThreadUnsubscribeParams,
    ThreadUnsubscribeResult, encode_line,
};
use agos_storage::Storage;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::collections::HashMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::net::Shutdown;
use std::os::unix::fs::{FileTypeExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};

const CLIENT_ID: &str = "cli";
const PLACEHOLDER_MESSAGE_ID: &str = "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f";

/// Errors returned while starting or running the server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerError {
    message: String,
}

impl ServerError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ServerError {}

struct SocketGuard {
    path: PathBuf,
}

impl SocketGuard {
    fn new(path: PathBuf) -> Self {
        Self { path }
    }
}

impl Drop for SocketGuard {
    fn drop(&mut self) {
        if let Ok(metadata) = fs::symlink_metadata(&self.path)
            && metadata.file_type().is_socket()
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

/// Injectable runtime ports for deterministic server tests.
pub struct ServerPorts {
    clock: Arc<dyn Clock>,
    id_generator: Box<dyn IdGenerator + Send>,
}

impl ServerPorts {
    /// Production ports using the system wall clock and UUIDv7 generator.
    pub fn system() -> Self {
        Self {
            clock: Arc::new(SystemClock),
            id_generator: Box::new(SystemIdGenerator::new()),
        }
    }

    /// Construct ports with an injected clock and ID generator.
    pub fn new(clock: Arc<dyn Clock>, id_generator: Box<dyn IdGenerator + Send>) -> Self {
        Self {
            clock,
            id_generator,
        }
    }
}

#[derive(Default)]
struct LifecycleState {
    accept_finished: bool,
    fatal_error: Option<String>,
}

struct ServerShared {
    kernel: Arc<Kernel>,
    hub: Arc<EventHub>,
    shutdown: AtomicBool,
    logger: Logger,
    next_connection_id: AtomicU64,
    connections: Mutex<HashMap<u64, UnixStream>>,
    connection_threads: Mutex<Vec<JoinHandle<()>>>,
    wake_tx: Mutex<Option<Sender<ThreadId>>>,
    lifecycle: Mutex<LifecycleState>,
    lifecycle_cv: Condvar,
}

impl ServerShared {
    fn send_wake(&self, thread_id: ThreadId) {
        let guard = lock_or_recover(&self.wake_tx);
        if let Some(tx) = guard.as_ref() {
            let _ = tx.send(thread_id);
        }
    }

    fn shutdown_connections(&self) {
        let connections = lock_or_recover(&self.connections);
        for stream in connections.values() {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }
}

fn lock_or_recover<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Running Agos server handle.
///
/// Dropping the handle stops the accept loop, disconnects active clients,
/// joins server threads, releases the single-instance lock, and removes the
/// socket file.
pub struct Server {
    shared: Option<Arc<ServerShared>>,
    accept_thread: Option<JoinHandle<()>>,
    wake_thread: Option<JoinHandle<()>>,
    lock_file: Option<File>,
    socket: PathBuf,
    _socket_guard: SocketGuard,
}

impl fmt::Debug for Server {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Server")
            .field("socket", &self.socket)
            .finish_non_exhaustive()
    }
}

impl Server {
    /// Start the server foreground runtime with production clock and IDs:
    /// create directories, acquire the single-instance lock, open/migrate
    /// storage, rebuild projections, bind the socket, and start serving.
    pub fn start(config: ServerConfig) -> Result<Self, ServerError> {
        Self::start_with_ports(config, ServerPorts::system())
    }

    /// Start the server with injected clock and ID generator ports.
    pub fn start_with_ports(config: ServerConfig, ports: ServerPorts) -> Result<Self, ServerError> {
        let ServerPorts {
            clock,
            id_generator,
        } = ports;
        let logger = Logger::new(config.log_level);
        logger.debug(format!(
            "resolved config home={} socket={} config={} mock_script={} log_level={}",
            config.home.display(),
            config.socket.display(),
            config.config_path.display(),
            config.mock_script_path.display(),
            config.log_level.as_str()
        ));

        create_private_dir(&config.home)?;
        let data_dir = config.home.join("data");
        let run_dir = config.home.join("run");
        create_private_dir(&data_dir)?;
        create_private_dir(&run_dir)?;
        logger.debug("created private runtime directories");
        logger.info(format!("home directory ready: {}", config.home.display()));

        let lock_path = run_dir.join("server.lock");
        let lock_file = acquire_lock(&lock_path)?;
        logger.debug(format!(
            "acquired single-instance lock {}",
            lock_path.display()
        ));

        let db_path = data_dir.join("agos.db");
        prepare_db_file(&db_path)?;
        let storage = Storage::open(&db_path).map_err(|error| {
            ServerError::new(format!(
                "failed to open database {}: {error}",
                db_path.display()
            ))
        })?;
        enforce_db_permissions(&data_dir)?;

        let driver = Arc::new(MockDriver::new(config.mock_script.clone()));
        let shared_ids = Arc::new(Mutex::new(id_generator));
        let kernel = Arc::new(Kernel::new(KernelConfig::new(
            storage,
            driver,
            clock,
            Box::new(SharedIdGenerator::new(Arc::clone(&shared_ids))),
        )));
        kernel.rebuild_projections().map_err(|error| {
            ServerError::new(format!(
                "failed to rebuild projections from event log in {}: {error}",
                db_path.display()
            ))
        })?;
        enforce_db_permissions(&data_dir)?;
        logger.debug("storage migrated and projections rebuilt");

        let hub = Arc::new(EventHub::with_parts(
            logger,
            Box::new(SharedIdGenerator::new(Arc::clone(&shared_ids))),
        ));
        kernel.add_turn_listener(Arc::clone(&hub) as Arc<dyn TurnEventListener>);

        prepare_socket_path(&config.socket)?;
        let listener = UnixListener::bind(&config.socket).map_err(|error| {
            ServerError::new(format!(
                "failed to bind Unix socket {}: {error}",
                config.socket.display()
            ))
        })?;
        let socket_guard = SocketGuard::new(config.socket.clone());
        fs::set_permissions(&config.socket, fs::Permissions::from_mode(0o600)).map_err(
            |error| {
                ServerError::new(format!(
                    "failed to set socket permissions on {}: {error}",
                    config.socket.display()
                ))
            },
        )?;
        let (wake_tx, wake_rx) = mpsc::channel::<ThreadId>();
        let kernel_for_wake = Arc::clone(&kernel);
        let wake_thread = thread::Builder::new()
            .name("agos-server-wake".to_owned())
            .spawn(move || wake_loop(wake_rx, kernel_for_wake))
            .map_err(|error| {
                ServerError::new(format!("failed to spawn wake worker thread: {error}"))
            })?;

        let shared = Arc::new(ServerShared {
            kernel,
            hub,
            shutdown: AtomicBool::new(false),
            logger,
            next_connection_id: AtomicU64::new(1),
            connections: Mutex::new(HashMap::new()),
            connection_threads: Mutex::new(Vec::new()),
            wake_tx: Mutex::new(Some(wake_tx)),
            lifecycle: Mutex::new(LifecycleState::default()),
            lifecycle_cv: Condvar::new(),
        });

        let accept_shared = Arc::clone(&shared);
        let accept_thread = match thread::Builder::new()
            .name("agos-server-accept".to_owned())
            .spawn(move || accept_loop(listener, accept_shared))
        {
            Ok(handle) => handle,
            Err(error) => {
                drop(shared);
                let _ = wake_thread.join();
                return Err(ServerError::new(format!(
                    "failed to spawn accept thread: {error}"
                )));
            }
        };

        logger.info(format!("listening on {}", config.socket.display()));
        logger.info("agos-server started");
        Ok(Self {
            shared: Some(shared),
            accept_thread: Some(accept_thread),
            wake_thread: Some(wake_thread),
            lock_file: Some(lock_file),
            socket: config.socket,
            _socket_guard: socket_guard,
        })
    }

    /// Path of the bound Unix domain socket.
    pub fn socket_path(&self) -> &Path {
        &self.socket
    }

    /// Wait until the server stops, returning a fatal accept-loop error if any.
    ///
    /// A healthy foreground server blocks here until terminated externally.
    pub fn wait(&self) -> Result<(), ServerError> {
        let Some(shared) = self.shared.as_ref() else {
            return Ok(());
        };
        let mut state = lock_or_recover(&shared.lifecycle);
        while !state.accept_finished {
            state = shared
                .lifecycle_cv
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        match &state.fatal_error {
            Some(error) => Err(ServerError::new(error.clone())),
            None => Ok(()),
        }
    }

    #[doc(hidden)]
    pub fn active_subscription_count(&self) -> usize {
        self.shared
            .as_ref()
            .map_or(0, |shared| shared.hub.active_subscription_count())
    }

    #[doc(hidden)]
    pub fn connection_thread_count(&self) -> usize {
        self.shared.as_ref().map_or(0, |shared| {
            lock_or_recover(&shared.connection_threads).len()
        })
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(shared) = self.shared.take() {
            shared.shutdown.store(true, Ordering::SeqCst);
            // Wake the blocking accept loop with a throwaway self-connection.
            let _ = UnixStream::connect(&self.socket);
            if let Some(handle) = self.accept_thread.take() {
                let _ = handle.join();
            }
            shared.shutdown_connections();
            let handles = {
                let mut threads = lock_or_recover(&shared.connection_threads);
                std::mem::take(&mut *threads)
            };
            for handle in handles {
                let _ = handle.join();
            }
            // Dropping the shared state closes the wake channel.
            drop(shared);
        }
        if let Some(handle) = self.wake_thread.take() {
            let _ = handle.join();
        }
        // Remove the socket while still holding the single-instance lock.
        if let Ok(metadata) = fs::symlink_metadata(&self.socket)
            && metadata.file_type().is_socket()
        {
            let _ = fs::remove_file(&self.socket);
        }
        self.lock_file.take();
    }
}

fn wake_loop(rx: Receiver<ThreadId>, kernel: Arc<Kernel>) {
    while let Ok(thread_id) = rx.recv() {
        loop {
            match kernel.run_wake_turn(&thread_id) {
                Ok(WakeOutcome::Completed { .. }) => {
                    // Drain additional pending waking messages for this thread.
                    continue;
                }
                Ok(WakeOutcome::Idle | WakeOutcome::Failed { .. }) => break,
                Err(_) => break,
            }
        }
    }
}

fn accept_loop(listener: UnixListener, shared: Arc<ServerShared>) {
    accept_loop_inner(listener, &shared);
    let mut lifecycle = lock_or_recover(&shared.lifecycle);
    lifecycle.accept_finished = true;
    shared.lifecycle_cv.notify_all();
}

fn accept_loop_inner(listener: UnixListener, shared: &Arc<ServerShared>) {
    loop {
        reap_finished_connection_threads(shared);
        if shared.shutdown.load(Ordering::SeqCst) {
            break;
        }
        match listener.accept() {
            Ok((stream, _)) => {
                if shared.shutdown.load(Ordering::SeqCst) {
                    break;
                }
                reap_finished_connection_threads(shared);
                let connection_id = shared.next_connection_id.fetch_add(1, Ordering::SeqCst);
                let writer_stream = match stream.try_clone() {
                    Ok(stream) => stream,
                    Err(error) => {
                        shared
                            .logger
                            .warn(format!("failed to clone accepted connection: {error}"));
                        continue;
                    }
                };
                let registered = match stream.try_clone() {
                    Ok(registered) => registered,
                    Err(error) => {
                        shared.logger.warn(format!(
                            "failed to register accepted connection {connection_id}: {error}"
                        ));
                        continue;
                    }
                };
                lock_or_recover(&shared.connections).insert(connection_id, registered);
                let connection_shared = Arc::clone(shared);
                let name = format!("agos-server-conn-{connection_id}");
                let read_stream = stream;
                let spawned = thread::Builder::new().name(name).spawn(move || {
                    connection_loop(
                        read_stream,
                        writer_stream,
                        connection_id,
                        Arc::clone(&connection_shared),
                    );
                    lock_or_recover(&connection_shared.connections).remove(&connection_id);
                });
                match spawned {
                    Ok(handle) => lock_or_recover(&shared.connection_threads).push(handle),
                    Err(error) => {
                        lock_or_recover(&shared.connections).remove(&connection_id);
                        shared
                            .logger
                            .warn(format!("failed to spawn connection thread: {error}"));
                    }
                }
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => {
                if !shared.shutdown.load(Ordering::SeqCst) {
                    let message = format!("accept loop failed: {error}");
                    shared.logger.error(&message);
                    {
                        let mut lifecycle = lock_or_recover(&shared.lifecycle);
                        lifecycle.fatal_error = Some(message);
                    }
                    shared.shutdown.store(true, Ordering::SeqCst);
                    shared.shutdown_connections();
                }
                break;
            }
        }
    }
}

fn reap_finished_connection_threads(shared: &ServerShared) {
    let mut handles = lock_or_recover(&shared.connection_threads);
    let mut remaining = Vec::with_capacity(handles.len());
    for handle in handles.drain(..) {
        if handle.is_finished() {
            let _ = handle.join();
        } else {
            remaining.push(handle);
        }
    }
    *handles = remaining;
}

fn connection_loop(
    mut reader: UnixStream,
    writer_stream: UnixStream,
    connection_id: u64,
    shared: Arc<ServerShared>,
) {
    let (tx, rx) = mpsc::channel::<WriterMessage>();
    let writer_handle = match thread::Builder::new()
        .name(format!("agos-server-writer-{connection_id}"))
        .spawn(move || writer_loop(writer_stream, rx))
    {
        Ok(handle) => handle,
        Err(error) => {
            shared
                .logger
                .warn(format!("failed to spawn writer thread: {error}"));
            return;
        }
    };
    let _fatal = read_loop(&mut reader, tx.clone(), connection_id, &shared);
    shared.hub.cleanup_connection(connection_id);
    drop(tx);
    // Never shutdown the shared socket before joining the writer on EOF: the
    // writer must drain queued responses/notifications and then close it.
    let _ = writer_handle.join();
}

fn writer_loop(mut stream: UnixStream, rx: Receiver<WriterMessage>) {
    while let Ok(message) = rx.recv() {
        match message {
            WriterMessage::Line(line) => {
                if stream
                    .write_all(&line)
                    .and_then(|()| stream.flush())
                    .is_err()
                {
                    break;
                }
            }
            WriterMessage::Close => break,
        }
    }
    let _ = stream.shutdown(Shutdown::Both);
}

fn read_loop(
    reader: &mut UnixStream,
    tx: WriterSender,
    connection_id: u64,
    shared: &Arc<ServerShared>,
) -> bool {
    let mut framer = agos_protocol::LineFramer::new();
    let mut buffer = [0_u8; 8192];
    loop {
        match reader.read(&mut buffer) {
            Ok(0) => return false,
            Ok(read) => {
                let batch = framer.push(&buffer[..read]);
                for line in batch.lines {
                    if process_line(&line, &tx, connection_id, shared) {
                        return true;
                    }
                }
                if let Some(error) = batch.error {
                    send_error(
                        &tx,
                        RequestId::Null,
                        RpcError::new(PARSE_ERROR, format!("Parse error: {error}")),
                        shared,
                    );
                    return true;
                }
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return false,
        }
    }
}

fn process_line(
    line: &[u8],
    tx: &WriterSender,
    connection_id: u64,
    shared: &Arc<ServerShared>,
) -> bool {
    if std::str::from_utf8(line).is_err() {
        send_error(
            tx,
            RequestId::Null,
            RpcError::new(PARSE_ERROR, "Parse error: invalid UTF-8 in NDJSON line"),
            shared,
        );
        return true;
    }
    let value: Value = match serde_json::from_slice(line) {
        Ok(value) => value,
        Err(error) => {
            send_error(
                tx,
                RequestId::Null,
                RpcError::new(PARSE_ERROR, format!("Parse error: {error}")),
                shared,
            );
            return false;
        }
    };
    match value {
        Value::Object(map) => {
            handle_object(map, tx, connection_id, shared);
            false
        }
        Value::Array(_) => {
            send_error(
                tx,
                RequestId::Null,
                RpcError::new(
                    INVALID_REQUEST,
                    "Invalid Request: JSON-RPC batch arrays are not supported",
                ),
                shared,
            );
            false
        }
        _ => {
            send_error(
                tx,
                RequestId::Null,
                RpcError::new(INVALID_REQUEST, "Invalid Request: expected a JSON object"),
                shared,
            );
            false
        }
    }
}

fn parse_request_id(value: &Value) -> Option<RequestId> {
    match value {
        Value::Null => Some(RequestId::Null),
        Value::String(value) => Some(RequestId::String(value.clone())),
        Value::Number(value) => Some(RequestId::Number(value.clone())),
        _ => None,
    }
}

fn handle_object(
    map: serde_json::Map<String, Value>,
    tx: &WriterSender,
    connection_id: u64,
    shared: &Arc<ServerShared>,
) {
    let parsed_id = match map.get("id") {
        None => None,
        Some(value) => match parse_request_id(value) {
            Some(id) => Some(id),
            None => {
                send_error(
                    tx,
                    RequestId::Null,
                    RpcError::new(INVALID_REQUEST, "Invalid Request: invalid id type"),
                    shared,
                );
                return;
            }
        },
    };
    let error_id = parsed_id.clone().unwrap_or(RequestId::Null);
    let version_ok = matches!(map.get("jsonrpc"), Some(Value::String(version)) if version == "2.0");
    if !version_ok {
        send_error(
            tx,
            error_id,
            RpcError::new(INVALID_REQUEST, "Invalid Request: jsonrpc must be \"2.0\""),
            shared,
        );
        return;
    }
    let method = match map.get("method") {
        Some(Value::String(method)) => method.clone(),
        _ => {
            send_error(
                tx,
                error_id,
                RpcError::new(INVALID_REQUEST, "Invalid Request: method must be a string"),
                shared,
            );
            return;
        }
    };
    // Valid JSON-RPC notifications (no id) are ignored without a response.
    let Some(request_id) = parsed_id else {
        return;
    };
    let params = map.get("params").cloned();
    match dispatch(connection_id, &request_id, &method, params, tx, shared) {
        Ok(DispatchOutcome::Response(response)) => {
            send_response(tx, request_id, &response, shared);
        }
        Ok(DispatchOutcome::Handled) => {}
        Err(error) => send_error(tx, request_id, error, shared),
    }
}

enum DispatchOutcome {
    Response(JsonRpcResponse),
    Handled,
}

fn dispatch(
    connection_id: u64,
    request_id: &RequestId,
    method: &str,
    params: Option<Value>,
    tx: &WriterSender,
    shared: &Arc<ServerShared>,
) -> Result<DispatchOutcome, RpcError> {
    match method {
        METHOD_BOT_CREATE => {
            let params: BotCreateParams = parse_params(params)?;
            let bot = shared
                .kernel
                .create_bot(params.name)
                .map_err(map_kernel_error)?;
            let result = BotCreateResult {
                bot: BotDto::from(bot),
            };
            success_response(request_id, &result)
        }
        METHOD_BOT_GET => {
            let params: BotGetParams = parse_params(params)?;
            let bot_id = params
                .into_domain()
                .map_err(|error| invalid_params(format!("invalid params: {error}")))?;
            let bot = shared
                .kernel
                .get_bot(&bot_id)
                .map_err(map_kernel_error)?
                .ok_or_else(|| not_found("bot_not_found", format!("bot not found: {bot_id}")))?;
            let result = BotGetResult {
                bot: BotDto::from(bot),
            };
            success_response(request_id, &result)
        }
        METHOD_THREAD_CREATE => {
            let params: ThreadCreateParams = parse_params(params)?;
            let bot_id = BotId::parse(&params.bot_id)
                .map_err(|error| invalid_params(format!("invalid params.bot_id: {error}")))?;
            let thread = shared
                .kernel
                .create_thread(&bot_id, params.title)
                .map_err(map_kernel_error)?;
            let result = ThreadCreateResult {
                thread: ThreadDto::from(thread),
            };
            success_response(request_id, &result)
        }
        METHOD_THREAD_GET => {
            let params: ThreadGetParams = parse_params(params)?;
            let thread_id = params
                .into_domain()
                .map_err(|error| invalid_params(format!("invalid params: {error}")))?;
            let snapshot = shared
                .kernel
                .thread_snapshot(&thread_id)
                .map_err(map_kernel_error)?
                .ok_or_else(|| {
                    not_found("thread_not_found", format!("thread not found: {thread_id}"))
                })?;
            let result = ThreadGetResult {
                thread: ThreadDto::from(snapshot.thread),
                messages: snapshot.messages.into_iter().map(Into::into).collect(),
            };
            success_response(request_id, &result)
        }
        METHOD_THREAD_SEND => {
            let params: ThreadSendParams = parse_params(params)?;
            let thread_id = ThreadId::parse(&params.thread_id)
                .map_err(|error| invalid_params(format!("invalid params.thread_id: {error}")))?;
            let wake = params.wake.unwrap_or(true);
            let dedup_key = params.dedup_key.clone();
            let placeholder =
                MessageId::parse(PLACEHOLDER_MESSAGE_ID).expect("placeholder message id is valid");
            let client_id = CLIENT_ID.to_owned();
            let validated = params
                .into_domain(
                    placeholder,
                    MessageSource::Client {
                        client_id: client_id.clone(),
                    },
                    Provenance::Client { client_id },
                    Timestamp::from_unix_millis(0),
                )
                .map_err(|error| invalid_params(error.to_string()))?;
            let content = validated.content().to_vec();
            let source = validated.source().clone();
            let mut request =
                SendMessageRequest::new(thread_id.clone(), source, content).with_wake(wake);
            if let Some(key) = dedup_key {
                request = request.with_dedup_key(key);
            }
            let outcome = shared
                .kernel
                .send_message(request)
                .map_err(map_kernel_error)?;
            let deduplicated = outcome.deduplicated;
            let result = ThreadSendResult {
                message: outcome.message.into(),
                deduplicated,
            };
            let response = JsonRpcResponse::success_typed(request_id.clone(), &result)
                .map_err(|error| internal_error(format!("failed to encode response: {error}")))?;
            send_response(tx, request_id.clone(), &response, shared);
            // Queue the RPC response before signaling the wake worker so any
            // turn notifications for this send are written after its response.
            if !deduplicated && wake {
                shared.send_wake(thread_id);
            }
            Ok(DispatchOutcome::Handled)
        }
        METHOD_THREAD_SUBSCRIBE => {
            let params: ThreadSubscribeParams = parse_params(params)?;
            let (thread_id, after_seq) = params
                .into_domain()
                .map_err(|error| invalid_params(format!("invalid params: {error}")))?;
            let exists = shared
                .kernel
                .get_thread(&thread_id)
                .map_err(map_kernel_error)?;
            if exists.is_none() {
                return Err(not_found(
                    "thread_not_found",
                    format!("thread not found: {thread_id}"),
                ));
            }
            match shared.hub.subscribe(
                shared.kernel.as_ref(),
                connection_id,
                tx.clone(),
                request_id.clone(),
                thread_id,
                after_seq,
            ) {
                Ok(()) => Ok(DispatchOutcome::Handled),
                Err(SubscribeError::Rpc(error)) => Err(error),
                Err(SubscribeError::Closed) => Ok(DispatchOutcome::Handled),
            }
        }
        METHOD_THREAD_UNSUBSCRIBE => {
            let params: ThreadUnsubscribeParams = parse_params(params)?;
            let subscription_id = params
                .into_domain()
                .map_err(|error| invalid_params(format!("invalid params: {error}")))?;
            if !shared
                .hub
                .unsubscribe(connection_id, subscription_id.as_str())
            {
                return Err(not_found(
                    "subscription_not_found",
                    format!("subscription not found: {subscription_id}"),
                ));
            }
            let result = ThreadUnsubscribeResult::default();
            success_response(request_id, &result)
        }
        other => Err(RpcError::new(
            METHOD_NOT_FOUND,
            format!("Method not found: {other}"),
        )),
    }
}

fn success_response<T: serde::Serialize>(
    request_id: &RequestId,
    result: &T,
) -> Result<DispatchOutcome, RpcError> {
    let response = JsonRpcResponse::success_typed(request_id.clone(), result)
        .map_err(|error| internal_error(format!("failed to encode response: {error}")))?;
    Ok(DispatchOutcome::Response(response))
}

fn parse_params<T: DeserializeOwned>(params: Option<Value>) -> Result<T, RpcError> {
    match params {
        Some(Value::Object(map)) => serde_json::from_value(Value::Object(map))
            .map_err(|error| invalid_params(format!("invalid params: {error}"))),
        Some(_) => Err(invalid_params("invalid params: expected an object")),
        None => Err(invalid_params("invalid params: params are required")),
    }
}

fn send_response(
    tx: &WriterSender,
    request_id: RequestId,
    response: &JsonRpcResponse,
    shared: &ServerShared,
) {
    match encode_line(response) {
        Ok(line) => {
            let _ = tx.send(WriterMessage::Line(line));
        }
        Err(error) => {
            let message = match &error {
                CodecError::LineTooLong { .. } => "response exceeds 1 MiB line limit".to_owned(),
                _ => format!("failed to encode response: {error}"),
            };
            send_error(
                tx,
                request_id,
                RpcError::new(INTERNAL_ERROR, message),
                shared,
            );
        }
    }
}

fn send_error(tx: &WriterSender, request_id: RequestId, error: RpcError, shared: &ServerShared) {
    let response = JsonRpcResponse::error(request_id, error);
    match encode_line(&response) {
        Ok(line) => {
            if tx.send(WriterMessage::Line(line)).is_err() {
                shared
                    .logger
                    .error("failed to write error response: connection writer is closed");
            }
        }
        Err(error) => {
            shared.logger.error(format!(
                "failed to encode error response: {error}; closing connection"
            ));
            let _ = tx.send(WriterMessage::Close);
        }
    }
}

fn create_private_dir(path: &Path) -> Result<(), ServerError> {
    fs::create_dir_all(path).map_err(|error| {
        ServerError::new(format!(
            "failed to create directory {}: {error}",
            path.display()
        ))
    })?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).map_err(|error| {
        ServerError::new(format!(
            "failed to set directory permissions on {}: {error}",
            path.display()
        ))
    })
}

fn acquire_lock(path: &Path) -> Result<File, ServerError> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(path)
        .map_err(|error| {
            ServerError::new(format!(
                "failed to open lock file {}: {error}",
                path.display()
            ))
        })?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(|error| {
        ServerError::new(format!(
            "failed to set lock file permissions on {}: {error}",
            path.display()
        ))
    })?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => Err(ServerError::new(format!(
            "another agos-server instance is already running (lock {} is held)",
            path.display()
        ))),
        Err(std::fs::TryLockError::Error(error)) => Err(ServerError::new(format!(
            "failed to acquire lock {}: {error}",
            path.display()
        ))),
    }
}

fn prepare_db_file(path: &Path) -> Result<(), ServerError> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(path)
        .map_err(|error| {
            ServerError::new(format!(
                "failed to create database file {}: {error}",
                path.display()
            ))
        })?;
    drop(file);
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(|error| {
        ServerError::new(format!(
            "failed to set database permissions on {}: {error}",
            path.display()
        ))
    })
}

fn enforce_db_permissions(data_dir: &Path) -> Result<(), ServerError> {
    for name in ["agos.db", "agos.db-wal", "agos.db-shm"] {
        let path = data_dir.join(name);
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.file_type().is_file() => {
                fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).map_err(|error| {
                    ServerError::new(format!(
                        "failed to set database permissions on {}: {error}",
                        path.display()
                    ))
                })?;
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(ServerError::new(format!(
                    "failed to inspect database file {}: {error}",
                    path.display()
                )));
            }
        }
    }
    Ok(())
}

fn prepare_socket_path(path: &Path) -> Result<(), ServerError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            if metadata.file_type().is_socket() {
                fs::remove_file(path).map_err(|error| {
                    ServerError::new(format!(
                        "failed to remove stale socket {}: {error}",
                        path.display()
                    ))
                })
            } else {
                Err(ServerError::new(format!(
                    "refusing to remove non-socket file at {}",
                    path.display()
                )))
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(ServerError::new(format!(
            "failed to inspect socket path {}: {error}",
            path.display()
        ))),
    }
}
