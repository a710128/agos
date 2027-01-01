//! Sole filesystem I/O boundary for the memory subsystem.
//!
//! Spec: docs/architecture/memory-store.md
//!
//! Every path is validated as a relative, slash-separated path below the
//! memory root. Symlinks are rejected at every component, files are UTF-8 text
//! only, new files are created with mode 0600, and directories are 0700.

use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// Filesystem error surface mapped from `std::io` without leaking real paths.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FsError {
    /// The relative path is empty, absolute, or contains traversal components.
    InvalidPath,
    /// A symlink was encountered where a regular file or directory is required.
    SymlinkRejected,
    /// A path component that must be a directory is not a directory.
    NotDirectory,
    /// A path component that must be a regular file is not a regular file.
    NotFile,
    /// The file already exists when exclusive creation was requested.
    AlreadyExists,
    /// The target does not exist.
    NotFound,
    /// The bytes are not valid UTF-8.
    InvalidUtf8,
    /// The bytes contain binary or disallowed control characters.
    BinaryContent,
    /// Another process holds the per-bot memory file lock.
    Locked,
    /// Underlying I/O error mapped to a generic message.
    Io(String),
}

impl std::fmt::Display for FsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidPath => f.write_str("invalid memory path"),
            Self::SymlinkRejected => f.write_str("symlink rejected in memory path"),
            Self::NotDirectory => f.write_str("memory path component is not a directory"),
            Self::NotFile => f.write_str("memory path is not a regular file"),
            Self::AlreadyExists => f.write_str("memory file already exists"),
            Self::NotFound => f.write_str("memory file not found"),
            Self::InvalidUtf8 => f.write_str("memory file is not valid UTF-8"),
            Self::BinaryContent => {
                f.write_str("memory content must be UTF-8 text without binary bytes")
            }
            Self::Locked => f.write_str("memory store is already locked"),
            Self::Io(message) => write!(f, "memory I/O error: {message}"),
        }
    }
}

impl std::error::Error for FsError {}

impl From<io::Error> for FsError {
    fn from(error: io::Error) -> Self {
        Self::Io(error.kind().to_string())
    }
}

/// Deterministic 64-bit FNV-1a hash rendered as 16 lowercase hex digits.
pub fn content_hash(bytes: &[u8]) -> String {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

/// Validate a relative slash-separated path below the memory root.
pub fn validate_rel(rel: &str) -> Result<(), FsError> {
    if rel.is_empty() || rel.starts_with('/') || rel.contains('\\') || rel.contains('\0') {
        return Err(FsError::InvalidPath);
    }
    for component in rel.split('/') {
        if component.is_empty() || component == "." || component == ".." {
            return Err(FsError::InvalidPath);
        }
    }
    Ok(())
}

/// Validate UTF-8 text content for memory files.
pub fn validate_text(text: &str) -> Result<(), FsError> {
    for ch in text.chars() {
        if ch == '\0' {
            return Err(FsError::BinaryContent);
        }
        let code = ch as u32;
        if code < 0x20 && ch != '\n' && ch != '\t' {
            return Err(FsError::BinaryContent);
        }
        if code == 0x7f {
            return Err(FsError::BinaryContent);
        }
    }
    Ok(())
}

fn reject_symlink_components(root: &Path, rel: &str) -> Result<PathBuf, FsError> {
    validate_rel(rel)?;
    let mut current = root.to_path_buf();
    let mut missing = false;
    for component in rel.split('/') {
        current.push(component);
        if missing {
            continue;
        }
        match fs::symlink_metadata(&current) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(FsError::SymlinkRejected);
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => missing = true,
            Err(error) => return Err(error.into()),
        }
    }
    Ok(current)
}

fn sync_dir_path(path: &Path) -> Result<(), FsError> {
    let dir = File::open(path)?;
    dir.sync_all()?;
    Ok(())
}

fn sync_parent(root: &Path, target: &Path) -> Result<(), FsError> {
    let parent = target.parent().unwrap_or(root);
    if parent.starts_with(root) {
        sync_dir_path(parent)
    } else {
        Ok(())
    }
}

/// Ensure the memory root directory exists with mode 0700.
pub fn ensure_root(root: &Path) -> Result<(), FsError> {
    if let Ok(meta) = fs::symlink_metadata(root) {
        if meta.file_type().is_symlink() {
            return Err(FsError::SymlinkRejected);
        }
        if !meta.is_dir() {
            return Err(FsError::NotDirectory);
        }
    } else {
        fs::create_dir_all(root)?;
    }
    set_dir_mode(root);
    Ok(())
}

/// Ensure a directory below `root` exists with mode 0700, rejecting symlinks.
pub fn ensure_dir(root: &Path, rel: &str) -> Result<(), FsError> {
    if rel.is_empty() {
        return Ok(());
    }
    let target = reject_symlink_components(root, rel)?;
    let mut current = root.to_path_buf();
    for component in rel.split('/') {
        current.push(component);
        match fs::symlink_metadata(&current) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(FsError::SymlinkRejected);
                }
                if !meta.is_dir() {
                    return Err(FsError::NotDirectory);
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                fs::create_dir(&current)?;
                set_dir_mode(&current);
            }
            Err(error) => return Err(error.into()),
        }
    }
    set_dir_mode(root);
    let _ = target;
    Ok(())
}

fn set_dir_mode(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o700));
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

fn set_file_mode_existing(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

fn open_options(mode: u32, create_new: bool, write: bool, read: bool) -> OpenOptions {
    let mut options = OpenOptions::new();
    options.read(read).write(write).create_new(create_new);
    if write && !create_new {
        options.create(true).truncate(false);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(mode);
    }
    #[cfg(not(unix))]
    {
        let _ = mode;
    }
    options
}

/// Read raw bytes for a relative file path; missing files return `None`.
pub fn read_bytes(root: &Path, rel: &str) -> Result<Option<Vec<u8>>, FsError> {
    let path = reject_symlink_components(root, rel)?;
    match fs::symlink_metadata(&path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(FsError::SymlinkRejected);
            }
            if !meta.is_file() {
                return Err(FsError::NotFile);
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    }
    match fs::read(&path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Read a UTF-8 text file for a relative path; missing files return `None`.
pub fn read_text(root: &Path, rel: &str) -> Result<Option<String>, FsError> {
    let Some(bytes) = read_bytes(root, rel)? else {
        return Ok(None);
    };
    decode_text(&bytes).map(Some)
}

fn decode_text(bytes: &[u8]) -> Result<String, FsError> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| FsError::InvalidUtf8)?
        .to_owned();
    validate_text(&text)?;
    Ok(text)
}

/// Write a new file exclusively with mode 0600 and fsync file and parent directory.
pub fn write_new_file(root: &Path, rel: &str, bytes: &[u8]) -> Result<(), FsError> {
    let path = reject_symlink_components(root, rel)?;
    if let Some(parent_rel) = rel.rsplit_once('/').map(|(parent, _)| parent) {
        ensure_dir(root, parent_rel)?;
    }
    if let Ok(meta) = fs::symlink_metadata(&path) {
        if meta.file_type().is_symlink() {
            return Err(FsError::SymlinkRejected);
        }
        return Err(FsError::AlreadyExists);
    }
    let mut file = open_options(0o600, true, true, false).open(&path)?;
    set_file_mode_existing(&path);
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    sync_parent(root, &path)?;
    Ok(())
}

/// Atomically replace a file by writing a sibling temp file, fsync, and rename.
pub fn write_file_atomic(root: &Path, rel: &str, bytes: &[u8]) -> Result<(), FsError> {
    validate_rel(rel)?;
    let temp_rel = format!("{rel}.tmp");
    let target = reject_symlink_components(root, rel)?;
    if let Some(parent_rel) = rel.rsplit_once('/').map(|(parent, _)| parent) {
        ensure_dir(root, parent_rel)?;
    }
    match fs::symlink_metadata(&target) {
        Ok(meta) if meta.file_type().is_symlink() => return Err(FsError::SymlinkRejected),
        Ok(meta) if !meta.is_file() => return Err(FsError::NotFile),
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let temp = reject_symlink_components(root, &temp_rel)?;
    if let Ok(meta) = fs::symlink_metadata(&temp) {
        if meta.file_type().is_symlink() {
            return Err(FsError::SymlinkRejected);
        }
        fs::remove_file(&temp)?;
    }
    let mut file = open_options(0o600, true, true, false).open(&temp)?;
    set_file_mode_existing(&temp);
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&temp, &target)?;
    sync_parent(root, &target)?;
    Ok(())
}

/// Rename a validated relative file, rejecting symlinks and fsyncing parents.
pub fn rename_file(root: &Path, from_rel: &str, to_rel: &str) -> Result<(), FsError> {
    let from = reject_symlink_components(root, from_rel)?;
    let to = reject_symlink_components(root, to_rel)?;
    if let Some(parent_rel) = to_rel.rsplit_once('/').map(|(parent, _)| parent) {
        ensure_dir(root, parent_rel)?;
    }
    let from_meta = fs::symlink_metadata(&from)?;
    if from_meta.file_type().is_symlink() {
        return Err(FsError::SymlinkRejected);
    }
    if !from_meta.is_file() {
        return Err(FsError::NotFile);
    }
    if let Ok(meta) = fs::symlink_metadata(&to) {
        if meta.file_type().is_symlink() {
            return Err(FsError::SymlinkRejected);
        }
        if !meta.is_file() {
            return Err(FsError::NotFile);
        }
    }
    fs::rename(&from, &to)?;
    sync_parent(root, &from)?;
    if from.parent() != to.parent() {
        sync_parent(root, &to)?;
    }
    Ok(())
}

/// Remove a file if it exists; symlinks are rejected.
pub fn remove_file_if_exists(root: &Path, rel: &str) -> Result<bool, FsError> {
    let path = reject_symlink_components(root, rel)?;
    match fs::symlink_metadata(&path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(FsError::SymlinkRejected);
            }
            if !meta.is_file() {
                return Err(FsError::NotFile);
            }
            fs::remove_file(&path)?;
            sync_parent(root, &path)?;
            Ok(true)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// Append raw bytes to an existing file and fsync it.
pub fn append_bytes(root: &Path, rel: &str, bytes: &[u8]) -> Result<(), FsError> {
    let path = reject_symlink_components(root, rel)?;
    let meta = fs::symlink_metadata(&path).map_err(|error| {
        if error.kind() == io::ErrorKind::NotFound {
            FsError::NotFound
        } else {
            error.into()
        }
    })?;
    if meta.file_type().is_symlink() {
        return Err(FsError::SymlinkRejected);
    }
    if !meta.is_file() {
        return Err(FsError::NotFile);
    }
    let mut file = open_options(0o600, false, true, false).open(&path)?;
    set_file_mode_existing(&path);
    file.seek(SeekFrom::End(0))?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    sync_parent(root, &path)?;
    Ok(())
}

/// Create or overwrite a file directly, fsyncing the file and parent directory.
pub fn write_replace_existing(root: &Path, rel: &str, bytes: &[u8]) -> Result<(), FsError> {
    let path = reject_symlink_components(root, rel)?;
    if let Some(parent_rel) = rel.rsplit_once('/').map(|(parent, _)| parent) {
        ensure_dir(root, parent_rel)?;
    }
    if let Ok(meta) = fs::symlink_metadata(&path) {
        if meta.file_type().is_symlink() {
            return Err(FsError::SymlinkRejected);
        }
        if !meta.is_file() {
            return Err(FsError::NotFile);
        }
    }
    let mut options = open_options(0o600, false, true, false);
    options.truncate(true);
    let mut file = options.open(&path)?;
    set_file_mode_existing(&path);
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    sync_parent(root, &path)?;
    Ok(())
}

/// Truncate or extend a file to `length`.
pub fn set_file_len(root: &Path, rel: &str, length: u64) -> Result<(), FsError> {
    let path = reject_symlink_components(root, rel)?;
    let meta = fs::symlink_metadata(&path).map_err(|error| {
        if error.kind() == io::ErrorKind::NotFound {
            FsError::NotFound
        } else {
            error.into()
        }
    })?;
    if meta.file_type().is_symlink() {
        return Err(FsError::SymlinkRejected);
    }
    if !meta.is_file() {
        return Err(FsError::NotFile);
    }
    let file = open_options(0o600, false, true, false).open(&path)?;
    file.set_len(length)?;
    file.sync_all()?;
    drop(file);
    sync_parent(root, &path)?;
    Ok(())
}

/// Return the byte length of a file, `None` when missing.
pub fn file_len(root: &Path, rel: &str) -> Result<Option<u64>, FsError> {
    let path = reject_symlink_components(root, rel)?;
    match fs::symlink_metadata(&path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(FsError::SymlinkRejected);
            }
            if !meta.is_file() {
                return Err(FsError::NotFile);
            }
            Ok(Some(meta.len()))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Return the last byte of a file, `None` when missing or empty.
pub fn last_byte(root: &Path, rel: &str) -> Result<Option<u8>, FsError> {
    let path = reject_symlink_components(root, rel)?;
    match fs::symlink_metadata(&path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(FsError::SymlinkRejected);
            }
            if !meta.is_file() {
                return Err(FsError::NotFile);
            }
            if meta.len() == 0 {
                return Ok(None);
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    }
    let mut file = File::open(&path)?;
    file.seek(SeekFrom::End(-1))?;
    let mut byte = [0_u8; 1];
    file.read_exact(&mut byte)?;
    Ok(Some(byte[0]))
}

/// If the file does not end with a newline, truncate to the last complete line.
pub fn truncate_incomplete_last_line(root: &Path, rel: &str) -> Result<bool, FsError> {
    let path = reject_symlink_components(root, rel)?;
    let meta = match fs::symlink_metadata(&path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    if meta.file_type().is_symlink() {
        return Err(FsError::SymlinkRejected);
    }
    if !meta.is_file() {
        return Err(FsError::NotFile);
    }
    let len = meta.len();
    if len == 0 {
        return Ok(false);
    }
    let mut file = OpenOptions::new().read(true).write(true).open(&path)?;
    file.seek(SeekFrom::End(-1))?;
    let mut last = [0_u8; 1];
    file.read_exact(&mut last)?;
    if last[0] == b'\n' {
        return Ok(false);
    }
    let mut position = len;
    let mut new_len = 0_u64;
    const CHUNK: u64 = 4096;
    while position > 0 {
        let read_len = position.min(CHUNK);
        let start = position - read_len;
        file.seek(SeekFrom::Start(start))?;
        let mut buffer = vec![0_u8; read_len as usize];
        file.read_exact(&mut buffer)?;
        if let Some(index) = buffer.iter().rposition(|byte| *byte == b'\n') {
            new_len = start + index as u64 + 1;
            break;
        }
        position = start;
    }
    file.set_len(new_len)?;
    file.sync_all()?;
    drop(file);
    sync_parent(root, &path)?;
    Ok(true)
}

/// Extract `[offset, offset + length)` bytes from a file, clamped to its length.
pub fn read_range(root: &Path, rel: &str, offset: u64, length: u64) -> Result<Vec<u8>, FsError> {
    let path = reject_symlink_components(root, rel)?;
    let meta = fs::symlink_metadata(&path).map_err(|error| {
        if error.kind() == io::ErrorKind::NotFound {
            FsError::NotFound
        } else {
            error.into()
        }
    })?;
    if meta.file_type().is_symlink() {
        return Err(FsError::SymlinkRejected);
    }
    if !meta.is_file() {
        return Err(FsError::NotFile);
    }
    if offset >= meta.len() || length == 0 {
        return Ok(Vec::new());
    }
    let available = (meta.len() - offset).min(length);
    let mut file = File::open(&path)?;
    file.seek(SeekFrom::Start(offset))?;
    let mut buffer = vec![0_u8; available as usize];
    file.read_exact(&mut buffer)?;
    Ok(buffer)
}

/// List sorted child names of a directory below `root`; missing returns empty.
pub fn list_dir_names(root: &Path, rel: &str) -> Result<Vec<String>, FsError> {
    if rel.is_empty() {
        return Ok(Vec::new());
    }
    let path = reject_symlink_components(root, rel)?;
    let meta = match fs::symlink_metadata(&path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    if meta.file_type().is_symlink() {
        return Err(FsError::SymlinkRejected);
    }
    if !meta.is_dir() {
        return Err(FsError::NotDirectory);
    }
    let mut names = Vec::new();
    for entry in fs::read_dir(&path)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        names.push(name);
    }
    names.sort();
    Ok(names)
}

/// Recursively list relative file paths below `rel`, sorted deterministically.
///
/// An empty `rel` lists files below the memory root itself.
pub fn list_files_recursive(root: &Path, rel: &str) -> Result<Vec<String>, FsError> {
    let mut files = Vec::new();
    let path = if rel.is_empty() {
        if let Ok(meta) = fs::symlink_metadata(root) {
            if meta.file_type().is_symlink() {
                return Err(FsError::SymlinkRejected);
            }
            if !meta.is_dir() {
                return Err(FsError::NotDirectory);
            }
        } else {
            return Ok(files);
        }
        root.to_path_buf()
    } else {
        reject_symlink_components(root, rel)?
    };
    let meta = match fs::symlink_metadata(&path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(files),
        Err(error) => return Err(error.into()),
    };
    if meta.file_type().is_symlink() {
        return Err(FsError::SymlinkRejected);
    }
    if !meta.is_dir() {
        return Err(FsError::NotDirectory);
    }
    let mut stack = vec![(path, rel.to_owned())];
    while let Some((dir_path, dir_rel)) = stack.pop() {
        let mut entries = Vec::new();
        for entry in fs::read_dir(&dir_path)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            entries.push(name);
        }
        entries.sort();
        let mut subdirs = Vec::new();
        for name in entries {
            let child_path = dir_path.join(&name);
            let child_rel = if dir_rel.is_empty() {
                name.clone()
            } else {
                format!("{dir_rel}/{name}")
            };
            let meta = fs::symlink_metadata(&child_path)?;
            if meta.file_type().is_symlink() {
                return Err(FsError::SymlinkRejected);
            }
            if meta.is_dir() {
                subdirs.push((child_path, child_rel));
            } else if meta.is_file() {
                files.push(child_rel);
            }
        }
        for subdir in subdirs.into_iter().rev() {
            stack.push(subdir);
        }
    }
    files.sort();
    Ok(files)
}

/// Streaming line reader for one file, opened through the validated I/O layer.
pub struct LineStream {
    reader: BufReader<File>,
    finished: bool,
}

impl LineStream {
    /// Read the next line without its line ending.
    pub fn next_line(&mut self) -> Option<Result<String, FsError>> {
        if self.finished {
            return None;
        }
        let mut raw = String::new();
        match self.reader.read_line(&mut raw) {
            Ok(0) => {
                self.finished = true;
                None
            }
            Ok(_) => {
                if raw.ends_with('\n') {
                    raw.pop();
                }
                match validate_text(&raw) {
                    Ok(()) => Some(Ok(raw)),
                    Err(error) => Some(Err(error)),
                }
            }
            Err(error) => {
                self.finished = true;
                Some(Err(error.into()))
            }
        }
    }
}

/// Open a streaming line reader; missing files return `None`.
pub fn open_line_stream(root: &Path, rel: &str) -> Result<Option<LineStream>, FsError> {
    let path = reject_symlink_components(root, rel)?;
    let meta = match fs::symlink_metadata(&path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if meta.file_type().is_symlink() {
        return Err(FsError::SymlinkRejected);
    }
    if !meta.is_file() {
        return Err(FsError::NotFile);
    }
    let file = File::open(&path)?;
    Ok(Some(LineStream {
        reader: BufReader::new(file),
        finished: false,
    }))
}

/// Flush a directory entry table by fsyncing the directory itself.
pub fn fsync_dir(root: &Path, rel: &str) -> Result<(), FsError> {
    let path = reject_symlink_components(root, rel)?;
    let meta = fs::symlink_metadata(&path).map_err(|error| {
        if error.kind() == io::ErrorKind::NotFound {
            FsError::NotFound
        } else {
            error.into()
        }
    })?;
    if meta.file_type().is_symlink() {
        return Err(FsError::SymlinkRejected);
    }
    if !meta.is_dir() {
        return Err(FsError::NotDirectory);
    }
    sync_dir_path(&path)
}

/// Exclusive per-bot file lock released when dropped.
pub struct FileLock {
    _file: File,
}

/// Acquire an exclusive non-blocking lock on `rel` below `root`.
pub fn try_acquire_lock(root: &Path, rel: &str) -> Result<FileLock, FsError> {
    let path = reject_symlink_components(root, rel)?;
    if let Some(parent_rel) = rel.rsplit_once('/').map(|(parent, _)| parent) {
        ensure_dir(root, parent_rel)?;
    }
    if let Ok(meta) = fs::symlink_metadata(&path) {
        if meta.file_type().is_symlink() {
            return Err(FsError::SymlinkRejected);
        }
        if !meta.is_file() {
            return Err(FsError::NotFile);
        }
    }
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options.open(&path)?;
    set_file_mode_existing(&path);
    match file.try_lock() {
        Ok(()) => Ok(FileLock { _file: file }),
        Err(TryLockError::WouldBlock) => Err(FsError::Locked),
        Err(TryLockError::Error(error)) => Err(error.into()),
    }
}

#[cfg(test)]
pub(crate) use test_support::*;

#[cfg(test)]
mod test_support {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

    /// Temporary home directory cleaned up on drop.
    pub(crate) struct TempHome {
        path: PathBuf,
    }

    impl TempHome {
        /// Create a fresh temporary directory under the system temp dir.
        pub(crate) fn new(tag: &str) -> Self {
            let counter = TEMP_COUNTER.fetch_add(1, Ordering::SeqCst);
            let pid = std::process::id();
            let mut path = std::env::temp_dir();
            path.push(format!("agos-memory-test-{tag}-{pid}-{counter}"));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).expect("create temp home");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o700));
            }
            Self { path }
        }

        /// Absolute path of the temp home.
        pub(crate) fn path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for TempHome {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    /// Read raw bytes from an absolute path in tests.
    pub(crate) fn abs_read(path: &Path) -> Option<Vec<u8>> {
        fs::read(path).ok()
    }

    /// Write bytes to an absolute path in tests.
    pub(crate) fn abs_write(path: &Path, bytes: &[u8]) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).expect("create parent");
        }
        fs::write(path, bytes).expect("write test file");
    }

    /// Remove an absolute path (file or directory) in tests.
    pub(crate) fn abs_remove(path: &Path) {
        if path.is_dir() {
            fs::remove_dir_all(path).expect("remove test dir");
        } else if path.exists() {
            fs::remove_file(path).expect("remove test file");
        }
    }

    /// Check whether an absolute path exists in tests.
    pub(crate) fn abs_exists(path: &Path) -> bool {
        fs::symlink_metadata(path).is_ok()
    }

    /// Append bytes to an absolute path in tests.
    pub(crate) fn abs_append(path: &Path, bytes: &[u8]) {
        use std::io::Write as _;
        let mut file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .expect("open for append");
        file.write_all(bytes).expect("append test bytes");
    }

    /// Set Unix mode bits on an absolute path in tests.
    #[cfg(unix)]
    pub(crate) fn abs_set_mode(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).expect("set mode");
    }

    /// Read Unix mode bits of an absolute path in tests.
    #[cfg(unix)]
    pub(crate) fn abs_mode(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        fs::symlink_metadata(path)
            .expect("stat path")
            .permissions()
            .mode()
            & 0o777
    }

    /// Create a symlink at `link` pointing at `target` in tests.
    #[cfg(unix)]
    pub(crate) fn abs_symlink(target: &Path, link: &Path) {
        if let Some(parent) = link.parent() {
            fs::create_dir_all(parent).expect("create symlink parent");
        }
        std::os::unix::fs::symlink(target, link).expect("create symlink");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_validation_rejects_traversal_and_absolute() {
        assert!(validate_rel("rules.md").is_ok());
        assert!(validate_rel("rules/a/b.md").is_ok());
        assert!(validate_rel("../escape").is_err());
        assert!(validate_rel("a/../../b").is_err());
        assert!(validate_rel("/abs").is_err());
        assert!(validate_rel("a//b").is_err());
        assert!(validate_rel("a\\b").is_err());
    }

    #[test]
    fn binary_and_utf8_are_rejected() {
        assert!(validate_text("ok\nline").is_ok());
        assert_eq!(validate_text("bad\0text"), Err(FsError::BinaryContent));
        assert_eq!(decode_text(&[0xff, 0xfe]), Err(FsError::InvalidUtf8));
    }

    #[test]
    fn new_files_and_dirs_use_private_modes_and_reject_symlink() {
        let home = TempHome::new("fs-modes");
        let root = home.path().join("memory");
        ensure_root(&root).expect("ensure root");
        ensure_dir(&root, "rules").expect("ensure dir");
        write_new_file(&root, "rules.md", b"# Rules\n").expect("write new");
        #[cfg(unix)]
        {
            assert_eq!(abs_mode(&root) & 0o077, 0);
            assert_eq!(abs_mode(&root.join("rules")) & 0o077, 0);
            assert_eq!(abs_mode(&root.join("rules.md")) & 0o077, 0);
        }
        assert_eq!(
            write_new_file(&root, "rules.md", b"x").unwrap_err(),
            FsError::AlreadyExists
        );
        #[cfg(unix)]
        {
            let link = root.join("link.md");
            abs_symlink(&root.join("rules.md"), &link);
            assert_eq!(
                read_text(&root, "link.md").unwrap_err(),
                FsError::SymlinkRejected
            );
            assert_eq!(
                write_new_file(&root, "link.md", b"x").unwrap_err(),
                FsError::SymlinkRejected
            );
        }
    }

    #[test]
    fn lock_is_exclusive_across_handles() {
        let home = TempHome::new("fs-lock");
        let root = home.path().join("memory");
        ensure_root(&root).expect("ensure root");
        let _guard = try_acquire_lock(&root, ".lock").expect("first lock");
        assert_eq!(
            try_acquire_lock(&root, ".lock").err(),
            Some(FsError::Locked)
        );
    }

    #[test]
    fn truncated_last_line_is_detected_and_fixed() {
        let home = TempHome::new("fs-tail");
        let root = home.path().join("memory");
        ensure_root(&root).expect("ensure root");
        write_new_file(&root, "j.jsonl", b"a\nb\npartial").expect("write");
        assert!(truncate_incomplete_last_line(&root, "j.jsonl").expect("truncate"));
        assert_eq!(
            read_text(&root, "j.jsonl").unwrap().as_deref(),
            Some("a\nb\n")
        );
        assert!(!truncate_incomplete_last_line(&root, "j.jsonl").expect("noop"));
    }
}
