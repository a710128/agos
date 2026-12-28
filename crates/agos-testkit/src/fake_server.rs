//! Scripted fake Unix-domain-socket JSON-RPC server and peer helpers.
//!
//! Spec: docs/architecture/protocol.md

use agos_protocol::{
    JsonRpcMessage, JsonRpcNotification, JsonRpcRequest, JsonRpcResponse, LineFramer,
    decode_message, encode_line,
};
use std::collections::VecDeque;
use std::io::{Read, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const DEFAULT_ACCEPT_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(5);

/// Scripted fake UDS JSON-RPC server for client and CLI tests.
///
/// The socket is bound synchronously before `start_at` returns. Each accepted
/// connection runs `script(peer, index)` on its own thread, so multiple
/// connections are served concurrently and each peer can issue ordered
/// responses, notifications, or raw lines. Call [`finish`] to join all
/// handler threads and propagate panics.
pub struct FakeUdsServer {
    path: PathBuf,
    stop: Arc<AtomicBool>,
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
        let stop = Arc::new(AtomicBool::new(false));
        let stop_thread = Arc::clone(&stop);
        let script = Arc::new(script);
        let join = thread::spawn(move || {
            let mut handlers: Vec<JoinHandle<()>> = Vec::with_capacity(connections);
            for index in 0..connections {
                let deadline = Instant::now() + DEFAULT_ACCEPT_TIMEOUT;
                let stream = loop {
                    if stop_thread.load(Ordering::Relaxed) {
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
                                panic!("timed out waiting for fake server connection {index}");
                            }
                            thread::sleep(Duration::from_millis(1));
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(error) => panic!("accept fake server connection {index}: {error}"),
                    }
                };
                let script = Arc::clone(&script);
                handlers.push(thread::spawn(move || script(FakePeer::new(stream), index)));
            }
            let mut panic_payload = None;
            for handler in handlers {
                if let Err(payload) = handler.join()
                    && panic_payload.is_none()
                {
                    panic_payload = Some(payload);
                }
            }
            if let Some(payload) = panic_payload {
                std::panic::resume_unwind(payload);
            }
        });
        Self {
            path,
            stop,
            join: Some(join),
        }
    }

    /// Borrow the bound socket path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Wait for all scripted connections and handlers, propagating panics.
    pub fn finish(mut self) {
        if let Some(handle) = self.join.take()
            && let Err(payload) = handle.join()
        {
            std::panic::resume_unwind(payload);
        }
    }
}

impl Drop for FakeUdsServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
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
