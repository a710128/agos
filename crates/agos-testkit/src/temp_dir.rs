//! Short private temporary directories and file helpers.
//!
//! Spec: docs/architecture/repository.md

use std::fs;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_TEMP_ID: AtomicU64 = AtomicU64::new(0);

/// Short-lived temporary directory with mode `0700`, removed on drop.
///
/// Names use a short prefix, process id, and process-local counter under
/// `/tmp` when available, keeping Unix socket paths well below the macOS
/// 104-byte `sun_path` limit. Names never use wall-clock time or randomness.
#[derive(Debug)]
pub struct TempDir {
    path: PathBuf,
}

impl TempDir {
    /// Create a temporary directory with the default short prefix.
    pub fn new() -> Self {
        Self::with_prefix("agt")
    }

    /// Create a temporary directory using a short caller-provided prefix.
    ///
    /// Keep the prefix short so socket paths created inside remain within the
    /// platform Unix socket path limit.
    pub fn with_prefix(prefix: &str) -> Self {
        let root = if Path::new("/tmp").is_dir() {
            PathBuf::from("/tmp")
        } else {
            std::env::temp_dir()
        };
        loop {
            let id = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
            let name = format!("{prefix}-{:x}-{id:x}", std::process::id());
            let path = root.join(name);
            match create_private_dir(&path) {
                Ok(()) => return Self { path },
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("create temp dir {}: {error}", path.display()),
            }
        }
    }

    /// Borrow the temporary directory path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Join a relative path inside the temporary directory.
    pub fn join(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }

    /// Path to a private `home` directory inside the temp root, creating it.
    pub fn home(&self) -> PathBuf {
        let home = self.path.join("home");
        create_private_dir_all(&home).unwrap_or_else(|error| {
            panic!("create temp home dir {}: {error}", home.display());
        });
        home
    }
}

impl Default for TempDir {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// Write UTF-8 contents to `path`, creating parent directories as needed.
pub fn write_file(path: &Path, contents: &str) {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).unwrap_or_else(|error| {
            panic!("create parent dir {}: {error}", parent.display());
        });
    }
    fs::write(path, contents)
        .unwrap_or_else(|error| panic!("write test file {}: {error}", path.display()));
}

fn create_private_dir(path: &Path) -> std::io::Result<()> {
    fs::DirBuilder::new().mode(0o700).create(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
}

fn create_private_dir_all(path: &Path) -> std::io::Result<()> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
}
