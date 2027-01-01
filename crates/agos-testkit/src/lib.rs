//! Test-only fixtures and helpers for Agos workspaces.
//!
//! Spec: docs/architecture/testing.md

#![forbid(unsafe_code)]

use serde_json::Value;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::Shutdown;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Maximum NDJSON frame payload exposed for raw client tests.
pub const MAX_FRAME_BYTES: usize = agos_protocol::MAX_LINE_BYTES;

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Temporary private home directory cleaned on drop.
#[derive(Debug)]
pub struct TestHome {
    root: PathBuf,
}

impl TestHome {
    /// Create a fresh temporary home directory under the system temp dir.
    pub fn new() -> Self {
        let id = TEMP_COUNTER.fetch_add(1, Ordering::SeqCst);
        let root = std::env::temp_dir().join(format!(
            "agos-testkit-{}-{}-{}",
            std::process::id(),
            id,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|duration| duration.as_nanos())
                .unwrap_or(0)
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("create temp home");
        let _ = std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700));
        Self { root }
    }

    /// Root home path.
    pub fn path(&self) -> &Path {
        &self.root
    }

    /// Path under this home.
    pub fn join(&self, rel: impl AsRef<Path>) -> PathBuf {
        self.root.join(rel)
    }

    /// Default socket path `<home>/run/agos.sock`.
    pub fn socket_path(&self) -> PathBuf {
        self.root.join("run").join("agos.sock")
    }

    /// Default database path `<home>/data/agos.db`.
    pub fn db_path(&self) -> PathBuf {
        self.root.join("data").join("agos.db")
    }

    /// Default config path `<home>/config.toml`.
    pub fn config_path(&self) -> PathBuf {
        self.root.join("config.toml")
    }

    /// Write UTF-8 text to a path relative to home, creating parent dirs.
    pub fn write_file(&self, rel: impl AsRef<Path>, contents: &str) -> PathBuf {
        let path = self.root.join(rel);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create parent");
        }
        std::fs::write(&path, contents).expect("write fixture file");
        let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
        path
    }
}

impl Default for TestHome {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for TestHome {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// Poll `predicate` until true or timeout; uses a short bounded interval.
pub fn wait_until<F: FnMut() -> bool>(timeout: Duration, mut predicate: F) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if predicate() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// Wait until a Unix socket accepts connections or timeout elapses.
pub fn wait_for_socket(path: &Path, timeout: Duration) -> bool {
    wait_until(timeout, || UnixStream::connect(path).is_ok())
}

/// Build a compact deterministic Mock script JSON string from step values.
pub fn mock_script_json(steps: Value) -> String {
    match steps {
        Value::Array(steps) => serde_json::json!({ "steps": steps }).to_string(),
        other => other.to_string(),
    }
}

/// Result of one raw client read attempt.
pub enum ReadOutcome {
    /// One parsed JSON line.
    Line(Value),
    /// Peer closed the connection.
    Eof,
    /// Read timed out before a full line arrived.
    Timeout,
}

/// Minimal raw NDJSON client for transport and protocol error tests.
pub struct RawClient {
    stream: UnixStream,
    reader: BufReader<UnixStream>,
}

impl RawClient {
    /// Connect to a Unix socket.
    pub fn connect(path: &Path) -> std::io::Result<Self> {
        let stream = UnixStream::connect(path)?;
        let reader_stream = stream.try_clone()?;
        Ok(Self {
            stream,
            reader: BufReader::new(reader_stream),
        })
    }

    /// Write raw bytes to the socket.
    pub fn write_raw(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.stream.write_all(bytes)?;
        self.stream.flush()
    }

    /// Write one line with a trailing newline.
    pub fn write_line(&mut self, line: &str) -> std::io::Result<()> {
        let mut bytes = line.as_bytes().to_vec();
        bytes.push(b'\n');
        self.write_raw(&bytes)
    }

    /// Read one JSON line, returning `Ok(None)` on timeout or EOF.
    pub fn read_json(&mut self, timeout: Duration) -> std::io::Result<Option<Value>> {
        match self.read_status(timeout)? {
            ReadOutcome::Line(value) => Ok(Some(value)),
            ReadOutcome::Eof | ReadOutcome::Timeout => Ok(None),
        }
    }

    /// Read one JSON line distinguishing EOF from timeout.
    pub fn read_status(&mut self, timeout: Duration) -> std::io::Result<ReadOutcome> {
        let deadline = Instant::now() + timeout;
        let mut line = Vec::new();
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(ReadOutcome::Timeout);
            }
            if let Err(error) = self.reader.get_ref().set_read_timeout(Some(remaining)) {
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::InvalidInput
                        | std::io::ErrorKind::NotConnected
                        | std::io::ErrorKind::BrokenPipe
                ) {
                    return Ok(ReadOutcome::Eof);
                }
                return Err(error);
            }
            line.clear();
            match self.reader.read_until(b'\n', &mut line) {
                Ok(0) => return Ok(ReadOutcome::Eof),
                Ok(_) => {
                    while matches!(line.last(), Some(b'\n') | Some(b'\r')) {
                        line.pop();
                    }
                    if line.iter().all(u8::is_ascii_whitespace) {
                        continue;
                    }
                    let value: Value = serde_json::from_slice(&line)
                        .map_err(|error| std::io::Error::other(error.to_string()))?;
                    return Ok(ReadOutcome::Line(value));
                }
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        || error.kind() == std::io::ErrorKind::TimedOut =>
                {
                    return Ok(ReadOutcome::Timeout);
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::InvalidInput
                            | std::io::ErrorKind::ConnectionReset
                            | std::io::ErrorKind::BrokenPipe
                            | std::io::ErrorKind::UnexpectedEof
                    ) =>
                {
                    return Ok(ReadOutcome::Eof);
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Close the connection.
    pub fn shutdown(&self) {
        let _ = self.stream.shutdown(Shutdown::Both);
    }
}

/// Subprocess server fixture that kills and reaps the server on drop.
pub struct ChildServer {
    child: Child,
    socket_path: PathBuf,
}

impl ChildServer {
    /// Spawn `binary` with `args` and wait for its socket to accept connections.
    pub fn spawn(
        binary: &Path,
        args: &[String],
        socket_path: PathBuf,
        timeout: Duration,
    ) -> Result<Self, String> {
        let child = Command::new(binary)
            .args(args)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .map_err(|error| format!("spawn {}: {error}", binary.display()))?;
        let mut server = Self { child, socket_path };
        if !wait_for_socket(&server.socket_path, timeout) {
            let _ = server.child.kill();
            let _ = server.child.wait();
            return Err(format!(
                "server socket {} did not become ready",
                server.socket_path.display()
            ));
        }
        Ok(server)
    }

    /// Socket path served by the child.
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Kill and reap the server.
    pub fn stop(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for ChildServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Read a file's bytes for assertions that need raw content.
pub fn read_bytes(path: &Path) -> std::io::Result<Vec<u8>> {
    let mut file = std::fs::File::open(path)?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok(bytes)
}
