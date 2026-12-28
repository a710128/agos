//! Scripted fake Unix-domain-socket JSON-RPC server and peer helpers.
//!
//! Spec: docs/architecture/protocol.md

use agos_protocol::{
    JsonRpcMessage, JsonRpcNotification, JsonRpcRequest, JsonRpcResponse, LineFramer,
    decode_message, encode_line,
};
use std::any::Any;
use std::collections::{BTreeMap, VecDeque};
use std::io::{Read, Write};
use std::net::Shutdown;
use std::os::unix::net::{UnixListener, UnixStream};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const DEFAULT_ACCEPT_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(5);

type PanicPayload = Box<dyn Any + Send + 'static>;

#[derive(Default)]
struct FakeServerShared {
    stop: AtomicBool,
    streams: Mutex<BTreeMap<usize, UnixStream>>,
    handlers: Mutex<Vec<JoinHandle<()>>>,
    panic: Mutex<Option<PanicPayload>>,
}

impl FakeServerShared {
    fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
        mutex
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn take_handlers(&self) -> Vec<JoinHandle<()>> {
        std::mem::take(&mut *Self::lock(&self.handlers))
    }
}

/// Scripted fake UDS JSON-RPC server for client and CLI tests.
///
/// The socket is bound synchronously before `start_at` returns. Each accepted
/// connection runs `script(peer, index)` on its own thread, so multiple
/// connections are served concurrently and each peer can issue ordered
/// responses, notifications, or raw lines. Call [`finish`] to join all
/// handler threads and propagate panics. Dropping without `finish` performs
/// best-effort cleanup: stop the acceptor, shut down active streams to unblock
/// handlers, and remove the socket file.
pub struct FakeUdsServer {
    path: PathBuf,
    shared: Arc<FakeServerShared>,
    join: Option<JoinHandle<()>>,
}

impl FakeUdsServer {
    /// Bind `socket_path` and script exactly `connections` accepted peers.
    ///
    /// The handler receives each peer together with its zero-based accept
    /// index. Handlers run concurrently; panics propagate on [`finish`].
    pub fn start_at<F>(socket_path: &Path, connections: usize, script: F) -> Self
    where
        F: Fn(FakePeer, usize) + Send + Sync + 'static,
    {
        let listener = UnixListener::bind(socket_path).unwrap_or_else(|error| {
            panic!("bind fake server socket {}: {error}", socket_path.display());
        });
        listener
            .set_nonblocking(true)
            .expect("set fake server listener nonblocking");
        let path = socket_path.to_path_buf();
        let shared = Arc::new(FakeServerShared::default());
        let shared_acceptor = Arc::clone(&shared);
        let script = Arc::new(script);
        let join = thread::spawn(move || {
            for index in 0..connections {
                let deadline = Instant::now() + DEFAULT_ACCEPT_TIMEOUT;
                let stream = loop {
                    if shared_acceptor.stop.load(Ordering::Relaxed) {
                        return;
                    }
                    match listener.accept() {
                        Ok((stream, _)) => {
                            stream
                                .set_nonblocking(false)
                                .expect("set accepted fake server stream blocking");
                            break stream;
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            if Instant::now() >= deadline {
                                if shared_acceptor.stop.load(Ordering::Relaxed) {
                                    return;
                                }
                                panic!("timed out waiting for fake server connection {index}");
                            }
                            thread::sleep(Duration::from_millis(1));
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(error) => panic!("accept fake server connection {index}: {error}"),
                    }
                };
                if let Ok(shutdown_stream) = stream.try_clone() {
                    FakeServerShared::lock(&shared_acceptor.streams).insert(index, shutdown_stream);
                }
                let script = Arc::clone(&script);
                let shared_handler = Arc::clone(&shared_acceptor);
                let handle = thread::spawn(move || {
                    let outcome = catch_unwind(AssertUnwindSafe(|| {
                        script(FakePeer::new(stream), index);
                    }));
                    if let Err(payload) = outcome {
                        let mut slot = FakeServerShared::lock(&shared_handler.panic);
                        if slot.is_none() {
                            *slot = Some(payload);
                        }
                    }
                    // Release this connection as soon as its handler finishes
                    // (normally or via panic) so clients observe EOF while the
                    // server remains alive.
                    let mut streams = FakeServerShared::lock(&shared_handler.streams);
                    if let Some(shutdown_stream) = streams.remove(&index) {
                        let _ = shutdown_stream.shutdown(Shutdown::Both);
                    }
                });
                FakeServerShared::lock(&shared_acceptor.handlers).push(handle);
            }
        });
        Self {
            path,
            shared,
            join: Some(join),
        }
    }

    /// Borrow the bound socket path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Wait for all scripted connections and handlers, propagating panics.
    pub fn finish(mut self) {
        let mut panic_payload = match self.join.take() {
            Some(handle) => handle.join().err(),
            None => None,
        };
        let handlers = self.shared.take_handlers();
        for handler in handlers {
            if let Err(payload) = handler.join()
                && panic_payload.is_none()
            {
                panic_payload = Some(payload);
            }
        }
        if panic_payload.is_none() {
            panic_payload = FakeServerShared::lock(&self.shared.panic).take();
        }
        if let Some(payload) = panic_payload {
            std::panic::resume_unwind(payload);
        }
    }
}

impl Drop for FakeUdsServer {
    fn drop(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.join.take() {
            // Stop and join the acceptor before shutting down streams so any
            // connection accepted during shutdown has already been registered
            // and is included in the shutdown sweep below.
            let _ = handle.join();
        }
        {
            let mut streams = FakeServerShared::lock(&self.shared.streams);
            let remaining = std::mem::take(&mut *streams);
            for (_, stream) in remaining {
                let _ = stream.shutdown(Shutdown::Both);
            }
        }
        // Detach remaining handlers; stream shutdown unblocks their I/O and
        // the wrapper suppresses panics on drop. Explicit finish still joins
        // handlers and propagates panics.
        let _ = self.shared.take_handlers();
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Server-side peer for one accepted fake UDS connection.
pub struct FakePeer {
    stream: UnixStream,
    framer: LineFramer,
    lines: VecDeque<Vec<u8>>,
}

impl FakePeer {
    /// Wrap an accepted stream with default read/write timeouts.
    pub fn new(stream: UnixStream) -> Self {
        let _ = stream.set_read_timeout(Some(DEFAULT_IO_TIMEOUT));
        let _ = stream.set_write_timeout(Some(DEFAULT_IO_TIMEOUT));
        Self {
            stream,
            framer: LineFramer::new(),
            lines: VecDeque::new(),
        }
    }

    /// Borrow the underlying stream.
    pub fn stream(&self) -> &UnixStream {
        &self.stream
    }

    /// Mutably borrow the underlying stream for raw framing or EOF tests.
    pub fn stream_mut(&mut self) -> &mut UnixStream {
        &mut self.stream
    }

    /// Read and decode the next JSON-RPC message from the client.
    pub fn read_message(&mut self) -> JsonRpcMessage {
        loop {
            if let Some(line) = self.lines.pop_front() {
                return decode_message(&line)
                    .unwrap_or_else(|error| panic!("decode fake peer line: {error}"));
            }
            let mut buffer = [0_u8; 8192];
            let read = match self.stream.read(&mut buffer) {
                Ok(read) => read,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => panic!("fake server read failed: {error}"),
            };
            assert!(read > 0, "client closed before sending an expected message");
            let batch = self.framer.push(&buffer[..read]);
            if let Some(error) = batch.error {
                panic!("fake server framing error: {error}");
            }
            self.lines.extend(batch.lines);
        }
    }

    /// Read the next client request, panicking on any other envelope kind.
    pub fn read_request(&mut self) -> JsonRpcRequest {
        match self.read_message() {
            JsonRpcMessage::Request(request) => request,
            other => panic!("expected request, got {other:?}"),
        }
    }

    /// Read the next client notification, panicking on any other envelope kind.
    pub fn read_notification(&mut self) -> JsonRpcNotification {
        match self.read_message() {
            JsonRpcMessage::Notification(notification) => notification,
            other => panic!("expected notification, got {other:?}"),
        }
    }

    /// Encode and write a JSON-RPC response line.
    pub fn write_response(&mut self, response: &JsonRpcResponse) {
        let bytes = encode_line(response).expect("encode response");
        self.write_raw(&bytes).expect("write response");
    }

    /// Encode and write a JSON-RPC notification line.
    pub fn write_notification(&mut self, notification: &JsonRpcNotification) {
        let bytes = encode_line(notification).expect("encode notification");
        self.write_raw(&bytes).expect("write notification");
    }

    /// Write raw bytes and flush, returning any I/O error.
    pub fn write_raw(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.stream.write_all(bytes)?;
        self.stream.flush()
    }

    /// Best-effort raw write for malformed or fatal framing tests.
    pub fn try_write_raw(&mut self, bytes: &[u8]) {
        let _ = self.stream.write_all(bytes);
        let _ = self.stream.flush();
    }

    /// Wait for a clean client EOF using the default I/O timeout.
    pub fn wait_for_eof(&mut self) {
        self.wait_for_eof_timeout(DEFAULT_IO_TIMEOUT);
    }

    /// Wait up to `timeout` for a clean client EOF, panicking on timeout/error.
    pub fn wait_for_eof_timeout(&mut self, timeout: Duration) {
        self.stream
            .set_read_timeout(Some(timeout))
            .expect("set fake server read timeout");
        let mut buffer = [0_u8; 64];
        loop {
            match self.stream.read(&mut buffer) {
                Ok(0) => return,
                Ok(_) => continue,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => panic!("expected clean EOF from client, got {error}"),
            }
        }
    }
}
