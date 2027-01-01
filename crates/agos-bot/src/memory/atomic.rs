//! Restricted UTF-8 text validation, secure path resolution, atomic writes,
//! staged multi-file application, and corrupt-file quarantine.
//!
//! Spec: docs/architecture/memory-store.md
//!
//! All ordinary file writes are staged in the target directory, fsynced, and
//! atomically renamed into place, followed by a parent directory fsync. Failed
//! writes never corrupt the old file and always clean temporary files.

use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};

use crate::memory::error::{MemoryError, MemoryResult};
use crate::memory::paths::MemoryPath;

/// Hard upper bound for one memory text file (8 MiB).
pub const MAX_FILE_BYTES: usize = 8 * 1024 * 1024;
/// Temporary file name marker used for stale-temp cleanup.
const TEMP_PREFIX: &str = ".agos-tmp-";

/// Validate bytes as UTF-8 text without NUL or disallowed control characters,
/// applying the source memory text file 8 MiB limit.
pub fn validate_text_bytes(bytes: &[u8]) -> Result<&str, MemoryError> {
    validate_text_bytes_with_limit(bytes, Some(MAX_FILE_BYTES))
}

fn validate_text_bytes_with_limit(
    bytes: &[u8],
    max_bytes: Option<usize>,
) -> Result<&str, MemoryError> {
    if max_bytes.is_some_and(|limit| bytes.len() > limit) {
        return Err(MemoryError::TooLarge(
            "file exceeds maximum memory text size".to_owned(),
        ));
    }
    let text = std::str::from_utf8(bytes).map_err(|_| MemoryError::InvalidUtf8)?;
    validate_text_str(text)?;
    Ok(text)
}

/// Validate a string as text without NUL or disallowed control characters.
pub fn validate_text_str(text: &str) -> Result<(), MemoryError> {
    if text
        .chars()
        .any(|ch| ch == '\0' || (ch.is_control() && ch != '\n' && ch != '\r' && ch != '\t'))
    {
        return Err(MemoryError::BinaryContent);
    }
    Ok(())
}

/// Construct the validated relative physical path of one logical path.
pub(crate) fn relative_path(path: &MemoryPath) -> PathBuf {
    match path {
        MemoryPath::Flat(category) => PathBuf::from(format!("{}.md", category.store_name())),
        MemoryPath::Shard { category, name } => {
            PathBuf::from(category.store_name()).join(format!("{name}.md"))
        }
        MemoryPath::Journal { date } => PathBuf::from("journal").join(format!("{date}.jsonl")),
    }
}

/// Create the per-Bot memory root (0700) while refusing symlinked components
/// below the caller-provided home directory.
pub(crate) fn ensure_memory_root(home: &Path, bot_id: &str) -> MemoryResult<PathBuf> {
    if home.as_os_str().is_empty() {
        return Err(MemoryError::InvalidPath("empty home directory".to_owned()));
    }
    if bot_id.is_empty() || bot_id.contains('/') || bot_id.contains('\\') || bot_id.contains("..") {
        return Err(MemoryError::InvalidPath("unsafe bot id".to_owned()));
    }
    if !home.exists() {
        fs::create_dir_all(home).map_err(|error| MemoryError::io("create_home", &error))?;
    } else if !fs::metadata(home).is_ok_and(|metadata| metadata.is_dir()) {
        return Err(MemoryError::InvalidPath(
            "home path must be a directory".to_owned(),
        ));
    }
    let mut current = home.to_path_buf();
    for component in ["bots", bot_id, "memory"] {
        current.push(component);
        match fs::symlink_metadata(&current) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() || !metadata.is_dir() {
                    return Err(MemoryError::InvalidPath(
                        "memory directory must be a real directory".to_owned(),
                    ));
                }
                // Tighten permissions of pre-existing memory directories too
                // (0700), not only newly created ones.
                restrict_dir_permissions(&current)?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let mut builder = DirBuilder::new();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::DirBuilderExt;
                    builder.mode(0o700);
                }
                builder
                    .create(&current)
                    .map_err(|error| MemoryError::io("create_dir", &error))?;
                restrict_dir_permissions(&current)?;
            }
            Err(error) => return Err(MemoryError::io("inspect", &error)),
        }
    }
    Ok(current)
}

/// Ensure the root exists and is a real directory.
pub(crate) fn ensure_root(root: &Path) -> MemoryResult<()> {
    match fs::symlink_metadata(root) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                return Err(MemoryError::InvalidPath(
                    "memory root must be a real directory".to_owned(),
                ));
            }
            Ok(())
        }
        Err(error) => Err(MemoryError::io("inspect", &error)),
    }
}

/// Best-effort tightening of every existing directory (0700) and regular file
/// (0600) below the memory root; symbolic links are skipped.
pub(crate) fn tighten_memory_tree_permissions(root: &Path) {
    fn visit(dir: &Path) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(metadata) = fs::symlink_metadata(&path) else {
                continue;
            };
            if metadata.file_type().is_symlink() {
                continue;
            }
            if metadata.is_dir() {
                let _ = restrict_dir_permissions(&path);
                visit(&path);
            } else if metadata.is_file() {
                let _ = restrict_file_permissions(&path);
            }
        }
    }
    let _ = restrict_dir_permissions(root);
    visit(root);
}

/// Resolve a validated relative path under `root`, rejecting symlinks at every
/// existing component. Optionally creates missing parent directories (0700).
pub(crate) fn resolve_secure(
    root: &Path,
    relative: &Path,
    create_parents: bool,
) -> MemoryResult<PathBuf> {
    ensure_root(root)?;
    let components: Vec<String> = relative
        .components()
        .map(|component| match component {
            Component::Normal(value) => value
                .to_str()
                .map(str::to_owned)
                .ok_or_else(|| MemoryError::InvalidPath("non-utf8 path component".to_owned())),
            _ => Err(MemoryError::InvalidPath(
                "path traversal component is not allowed".to_owned(),
            )),
        })
        .collect::<MemoryResult<Vec<_>>>()?;
    if components.is_empty() {
        return Err(MemoryError::InvalidPath("empty relative path".to_owned()));
    }
    let mut current = root.to_path_buf();
    for (index, component) in components.iter().enumerate() {
        let is_last = index + 1 == components.len();
        current.push(component);
        match fs::symlink_metadata(&current) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() {
                    return Err(MemoryError::InvalidPath(
                        "symbolic link is not allowed in memory namespace".to_owned(),
                    ));
                }
                if !is_last && !metadata.is_dir() {
                    return Err(MemoryError::InvalidPath(
                        "memory parent component is not a directory".to_owned(),
                    ));
                }
                if is_last && metadata.is_dir() {
                    return Err(MemoryError::InvalidPath(
                        "memory file path points to a directory".to_owned(),
                    ));
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if is_last {
                    return Ok(current);
                }
                if !create_parents {
                    // No physical parent exists yet; the path cannot be a
                    // symlink. Reconstruct the remaining validated components.
                    let mut unresolved = current.clone();
                    for rest in &components[index + 1..] {
                        unresolved.push(rest);
                    }
                    return Ok(unresolved);
                }
                let mut builder = DirBuilder::new();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::DirBuilderExt;
                    builder.mode(0o700);
                }
                builder
                    .create(&current)
                    .map_err(|error| MemoryError::io("create_dir", &error))?;
                restrict_dir_permissions(&current)?;
            }
            Err(error) => return Err(MemoryError::io("inspect", &error)),
        }
    }
    Ok(current)
}

/// Resolve an existing directory below `root` without following symbolic links.
/// Returns `Ok(None)` when any directory component does not exist.
pub(crate) fn resolve_existing_dir_secure(
    root: &Path,
    relative: &Path,
) -> MemoryResult<Option<PathBuf>> {
    ensure_root(root)?;
    let components: Vec<String> = relative
        .components()
        .map(|component| match component {
            Component::Normal(value) => value
                .to_str()
                .map(str::to_owned)
                .ok_or_else(|| MemoryError::InvalidPath("non-utf8 path component".to_owned())),
            _ => Err(MemoryError::InvalidPath(
                "path traversal component is not allowed".to_owned(),
            )),
        })
        .collect::<MemoryResult<Vec<_>>>()?;
    if components.is_empty() {
        return Ok(Some(root.to_path_buf()));
    }
    let mut current = root.to_path_buf();
    for component in components {
        current.push(component);
        match fs::symlink_metadata(&current) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() || !metadata.is_dir() {
                    return Err(MemoryError::InvalidPath(
                        "memory directory path must not be a symlink or file".to_owned(),
                    ));
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(MemoryError::io("inspect", &error)),
        }
    }
    Ok(Some(current))
}

/// Read a text file optionally; missing files return `Ok(None)`. Corrupt text
/// returns a content error that callers diagnose/quarantine.
pub(crate) fn read_optional_text(root: &Path, relative: &Path) -> MemoryResult<Option<String>> {
    read_optional_text_with_limit(root, relative, Some(MAX_FILE_BYTES))
}

/// Read a derived-index text file optionally without the source file size cap.
pub(crate) fn read_optional_text_unbounded(
    root: &Path,
    relative: &Path,
) -> MemoryResult<Option<String>> {
    read_optional_text_with_limit(root, relative, None)
}

fn read_optional_text_with_limit(
    root: &Path,
    relative: &Path,
    max_bytes: Option<usize>,
) -> MemoryResult<Option<String>> {
    let path = resolve_secure(root, relative, false)?;
    let metadata = match fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(MemoryError::io("inspect", &error)),
    };
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(MemoryError::InvalidPath(
            "memory text file must be a regular file".to_owned(),
        ));
    }
    if max_bytes.is_some_and(|limit| metadata.len() > limit as u64) {
        return Err(MemoryError::TooLarge(
            "file exceeds maximum memory text size".to_owned(),
        ));
    }
    let bytes = fs::read(&path).map_err(|error| MemoryError::io("read", &error))?;
    let text = validate_text_bytes_with_limit(&bytes, max_bytes)?.to_owned();
    Ok(Some(text))
}

/// Atomically replace an already resolved destination path with validated
/// text bytes.
fn atomic_write_resolved(destination: &Path, bytes: &[u8], temp_seq: &mut u64) -> MemoryResult<()> {
    validate_text_bytes(bytes)?;
    let parent = destination
        .parent()
        .ok_or_else(|| MemoryError::InvalidPath("destination has no parent".to_owned()))?;
    let file_name = destination
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| MemoryError::InvalidPath("destination has no file name".to_owned()))?;
    match fs::symlink_metadata(destination) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            return Err(MemoryError::InvalidPath(
                "refusing to replace a symbolic link".to_owned(),
            ));
        }
        Ok(metadata) if metadata.is_dir() => {
            return Err(MemoryError::InvalidPath(
                "refusing to replace a directory".to_owned(),
            ));
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(MemoryError::io("inspect", &error)),
    }
    *temp_seq += 1;
    let temp_name = format!("{TEMP_PREFIX}{}-{file_name}", *temp_seq);
    let temp_path = parent.join(temp_name);
    let result = (|| -> MemoryResult<()> {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options
            .open(&temp_path)
            .map_err(|error| MemoryError::io("create_temp", &error))?;
        file.write_all(bytes)
            .map_err(|error| MemoryError::io("write", &error))?;
        file.sync_all()
            .map_err(|error| MemoryError::io("fsync", &error))?;
        drop(file);
        restrict_file_permissions(&temp_path)?;
        fs::rename(&temp_path, destination).map_err(|error| MemoryError::io("rename", &error))?;
        fsync_directory(parent)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp_path);
    }
    result
}

/// Apply a validated set of text files as one staged multi-file operation.
///
/// Every file is validated and staged (temp + fsync) before any rename. If
/// staging or replacement fails, previously replaced files are restored and
/// temporary files are cleaned up.
pub(crate) fn apply_staged_text_files(
    root: &Path,
    files: &[(PathBuf, Vec<u8>)],
    temp_seq: &mut u64,
) -> MemoryResult<()> {
    apply_staged_text_files_with_limit(root, files, temp_seq, true)
}

/// Apply staged derived-index files without the source 8 MiB text cap.
pub(crate) fn apply_staged_text_files_unbounded(
    root: &Path,
    files: &[(PathBuf, Vec<u8>)],
    temp_seq: &mut u64,
) -> MemoryResult<()> {
    apply_staged_text_files_with_limit(root, files, temp_seq, false)
}

fn apply_staged_text_files_with_limit(
    root: &Path,
    files: &[(PathBuf, Vec<u8>)],
    temp_seq: &mut u64,
    enforce_limit: bool,
) -> MemoryResult<()> {
    if files.is_empty() {
        return Ok(());
    }
    let mut seen = std::collections::BTreeSet::new();
    let max_bytes = enforce_limit.then_some(MAX_FILE_BYTES);
    for (relative, bytes) in files {
        validate_text_bytes_with_limit(bytes, max_bytes)?;
        if !seen.insert(relative.clone()) {
            return Err(MemoryError::StagedWrite(
                "duplicate path in staged write set".to_owned(),
            ));
        }
    }
    let mut staged: Vec<(PathBuf, PathBuf)> = Vec::new();
    let mut prepare_result: MemoryResult<()> = Ok(());
    for (relative, bytes) in files {
        let destination = match resolve_secure(root, relative, true) {
            Ok(path) => path,
            Err(error) => {
                prepare_result = Err(error);
                break;
            }
        };
        match stage_temp_file(&destination, bytes, temp_seq) {
            Ok(temp) => staged.push((destination, temp)),
            Err(error) => {
                prepare_result = Err(error);
                break;
            }
        }
    }
    if let Err(error) = prepare_result {
        for (_, temp) in &staged {
            let _ = fs::remove_file(temp);
        }
        return Err(error);
    }
    let mut backups: Vec<(PathBuf, Option<Vec<u8>>)> = Vec::new();
    for (destination, _) in &staged {
        match fs::read(destination) {
            Ok(bytes) => backups.push((destination.clone(), Some(bytes))),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                backups.push((destination.clone(), None));
            }
            Err(error) => {
                for (_, temp) in &staged {
                    let _ = fs::remove_file(temp);
                }
                return Err(MemoryError::io("read", &error));
            }
        }
    }
    let mut applied: Vec<usize> = Vec::new();
    let mut failure: Option<MemoryError> = None;
    for (index, (destination, temp)) in staged.iter().enumerate() {
        match fs::rename(temp, destination) {
            Ok(()) => applied.push(index),
            Err(error) => {
                failure = Some(MemoryError::io("rename", &error));
                break;
            }
        }
    }
    if let Some(error) = failure {
        for index in applied.iter().rev() {
            let (destination, backup) = &backups[*index];
            match backup {
                Some(bytes) => {
                    let _ = atomic_write_resolved(destination, bytes, temp_seq);
                }
                None => {
                    let _ = fs::remove_file(destination);
                }
            }
        }
        for (index, (_, temp)) in staged.iter().enumerate() {
            if !applied.contains(&index) {
                let _ = fs::remove_file(temp);
            }
        }
        return Err(error);
    }
    let mut parents = std::collections::BTreeSet::new();
    for (destination, _) in &staged {
        if let Some(parent) = destination.parent() {
            parents.insert(parent.to_path_buf());
        }
    }
    for parent in parents {
        fsync_directory(&parent)?;
    }
    Ok(())
}

fn stage_temp_file(destination: &Path, bytes: &[u8], temp_seq: &mut u64) -> MemoryResult<PathBuf> {
    let parent = destination
        .parent()
        .ok_or_else(|| MemoryError::InvalidPath("staged destination has no parent".to_owned()))?;
    let file_name = destination
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| {
            MemoryError::InvalidPath("staged destination has no file name".to_owned())
        })?;
    match fs::symlink_metadata(destination) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            return Err(MemoryError::InvalidPath(
                "refusing to replace a symbolic link".to_owned(),
            ));
        }
        Ok(metadata) if metadata.is_dir() => {
            return Err(MemoryError::InvalidPath(
                "refusing to replace a directory".to_owned(),
            ));
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(MemoryError::io("inspect", &error)),
    }
    *temp_seq += 1;
    let temp_path = parent.join(format!("{TEMP_PREFIX}{}-{file_name}", *temp_seq));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let result = (|| -> MemoryResult<()> {
        let mut file = options
            .open(&temp_path)
            .map_err(|error| MemoryError::io("create_temp", &error))?;
        file.write_all(bytes)
            .map_err(|error| MemoryError::io("write", &error))?;
        file.sync_all()
            .map_err(|error| MemoryError::io("fsync", &error))?;
        drop(file);
        restrict_file_permissions(&temp_path)?;
        Ok(())
    })();
    match result {
        Ok(()) => Ok(temp_path),
        Err(error) => {
            let _ = fs::remove_file(&temp_path);
            Err(error)
        }
    }
}

/// Append validated UTF-8 text bytes to a logical file using O_APPEND semantics
/// and fsync; used only for append-only journal files.
pub(crate) fn append_text_bytes(root: &Path, relative: &Path, bytes: &[u8]) -> MemoryResult<()> {
    validate_text_bytes(bytes)?;
    let destination = resolve_secure(root, relative, true)?;
    let existing_len = match fs::symlink_metadata(&destination) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            return Err(MemoryError::InvalidPath(
                "refusing to append to a symbolic link".to_owned(),
            ));
        }
        Ok(metadata) if metadata.is_dir() => {
            return Err(MemoryError::InvalidPath(
                "refusing to append to a directory".to_owned(),
            ));
        }
        Ok(metadata) => metadata.len(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
        Err(error) => return Err(MemoryError::io("inspect", &error)),
    };
    let appended_len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    if existing_len.saturating_add(appended_len) > MAX_FILE_BYTES as u64 {
        return Err(MemoryError::TooLarge(
            "journal file would exceed maximum memory text size".to_owned(),
        ));
    }
    let mut options = OpenOptions::new();
    options.append(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(&destination)
        .map_err(|error| MemoryError::io("open_append", &error))?;
    file.write_all(bytes)
        .map_err(|error| MemoryError::io("append", &error))?;
    file.sync_all()
        .map_err(|error| MemoryError::io("fsync", &error))?;
    drop(file);
    restrict_file_permissions(&destination)?;
    let Some(parent) = destination.parent() else {
        return Ok(());
    };
    fsync_directory(parent)
}

/// Outcome of a sibling backup request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BackupOutcome {
    /// A new backup file was created.
    Created,
    /// An identical existing backup was reused; no new file was created.
    Reused,
    /// No source file existed / nothing backed up.
    NotNeeded,
}

/// Back up an existing regular memory file to a sibling `.bak[.N]` path without
/// overwriting existing backups. Identical existing backup content is reused
/// instead of creating unbounded `.bak.N` copies.
pub(crate) fn backup_relative(root: &Path, relative: &Path) -> MemoryResult<BackupOutcome> {
    let path = resolve_secure(root, relative, false)?;
    let metadata = match fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(BackupOutcome::NotNeeded);
        }
        Err(error) => return Err(MemoryError::io("inspect", &error)),
    };
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Ok(BackupOutcome::NotNeeded);
    }
    let bytes = fs::read(&path).map_err(|error| MemoryError::io("read", &error))?;
    let parent = path
        .parent()
        .ok_or_else(|| MemoryError::InvalidPath("backup path has no parent".to_owned()))?;
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| MemoryError::InvalidPath("backup path has no file name".to_owned()))?;
    let backup_prefix = format!("{file_name}.bak");
    if let Ok(entries) = fs::read_dir(parent) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name != backup_prefix && !name.starts_with(&format!("{backup_prefix}.")) {
                continue;
            }
            let candidate = entry.path();
            let Ok(meta) = fs::symlink_metadata(&candidate) else {
                continue;
            };
            if meta.file_type().is_symlink() || !meta.is_file() {
                continue;
            }
            if fs::read(&candidate).ok().as_deref() == Some(bytes.as_slice()) {
                return Ok(BackupOutcome::Reused);
            }
        }
    }
    for attempt in 0..10_000_u32 {
        let backup_name = if attempt == 0 {
            backup_prefix.clone()
        } else {
            format!("{backup_prefix}.{attempt}")
        };
        let backup_path = parent.join(backup_name);
        if fs::symlink_metadata(&backup_path).is_ok() {
            continue;
        }
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options
            .open(&backup_path)
            .map_err(|error| MemoryError::io("create_backup", &error))?;
        file.write_all(&bytes)
            .map_err(|error| MemoryError::io("write", &error))?;
        file.sync_all()
            .map_err(|error| MemoryError::io("fsync", &error))?;
        drop(file);
        restrict_file_permissions(&backup_path)?;
        fsync_directory(parent)?;
        return Ok(BackupOutcome::Created);
    }
    Err(MemoryError::StagedWrite(
        "unable to allocate backup file name".to_owned(),
    ))
}

/// Return whether an existing journal file ends with a newline byte.
pub(crate) fn file_ends_with_newline(root: &Path, relative: &Path) -> MemoryResult<bool> {
    let path = resolve_secure(root, relative, false)?;
    let metadata = match fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(true),
        Err(error) => return Err(MemoryError::io("inspect", &error)),
    };
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(MemoryError::InvalidPath(
            "journal path must be a regular file".to_owned(),
        ));
    }
    if metadata.len() == 0 {
        return Ok(true);
    }
    let mut file = File::open(&path).map_err(|error| MemoryError::io("open", &error))?;
    file.seek(SeekFrom::End(-1))
        .map_err(|error| MemoryError::io("seek", &error))?;
    let mut byte = [0_u8; 1];
    file.read_exact(&mut byte)
        .map_err(|error| MemoryError::io("read", &error))?;
    Ok(byte[0] == b'\n')
}

/// Move a corrupt source file aside without overwriting an existing backup.
pub(crate) fn quarantine_relative(root: &Path, relative: &Path) -> MemoryResult<bool> {
    let path = resolve_secure(root, relative, false)?;
    let metadata = match fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(MemoryError::io("inspect", &error)),
    };
    if metadata.is_dir() {
        return Ok(false);
    }
    let parent = path
        .parent()
        .ok_or_else(|| MemoryError::InvalidPath("quarantine path has no parent".to_owned()))?;
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| MemoryError::InvalidPath("quarantine path has no file name".to_owned()))?;
    for attempt in 0..10_000_u32 {
        let backup_name = if attempt == 0 {
            format!("{file_name}.corrupt")
        } else {
            format!("{file_name}.corrupt.{attempt}")
        };
        let backup = parent.join(backup_name);
        if fs::symlink_metadata(&backup).is_ok() {
            continue;
        }
        fs::rename(&path, &backup).map_err(|error| MemoryError::io("quarantine", &error))?;
        fsync_directory(parent)?;
        return Ok(true);
    }
    Err(MemoryError::StagedWrite(
        "unable to allocate quarantine backup name".to_owned(),
    ))
}

/// Recursively remove stale atomic-write temp files inside the memory root.
pub(crate) fn cleanup_stale_temp_files(root: &Path) {
    fn visit(dir: &Path) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(metadata) = fs::symlink_metadata(&path) else {
                continue;
            };
            if metadata.file_type().is_symlink() {
                continue;
            }
            if metadata.is_dir() {
                visit(&path);
            } else if metadata.is_file()
                && path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with(TEMP_PREFIX))
            {
                let _ = fs::remove_file(&path);
            }
        }
    }
    visit(root);
}

fn fsync_directory(path: &Path) -> MemoryResult<()> {
    let dir = File::open(path).map_err(|error| MemoryError::io("open_dir", &error))?;
    dir.sync_all()
        .map_err(|error| MemoryError::io("fsync_dir", &error))
}

fn restrict_dir_permissions(path: &Path) -> MemoryResult<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let permissions = fs::Permissions::from_mode(0o700);
        fs::set_permissions(path, permissions)
            .map_err(|error| MemoryError::io("chmod_dir", &error))?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

fn restrict_file_permissions(path: &Path) -> MemoryResult<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let permissions = fs::Permissions::from_mode(0o600);
        fs::set_permissions(path, permissions)
            .map_err(|error| MemoryError::io("chmod_file", &error))?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}
