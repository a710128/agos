//! Optional atomic file write helper for plugin business data stores.

use crate::{PluginError, PluginErrorKind};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Component, Path, PathBuf};

/// Atomically write `bytes` to `path`: temp file + fsync + rename + parent dir fsync.
///
/// Rejects symlink targets and parent traversal; writes files with 0600 permissions
/// on Unix.
pub fn atomic_write_file(path: impl AsRef<Path>, bytes: &[u8]) -> Result<(), PluginError> {
    let path = path.as_ref();
    validate_path(path)?;
    let parent = path.parent().ok_or_else(|| {
        PluginError::new(
            agos_thread::plugin_hooks::PluginErrorKind::OpenFailed,
            "atomic_write_file requires a parent directory",
        )
    })?;
    if !parent.exists() {
        return Err(PluginError::new(
            agos_thread::plugin_hooks::PluginErrorKind::OpenFailed,
            format!("parent directory {} does not exist", parent.display()),
        ));
    }
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| {
            PluginError::new(
                agos_thread::plugin_hooks::PluginErrorKind::OpenFailed,
                "atomic_write_file requires a utf-8 file name",
            )
        })?;
    let tmp = parent.join(format!(".{file_name}.{}.tmp", std::process::id()));
    if tmp.exists() || tmp.symlink_metadata().is_ok() {
        let _ = fs::remove_file(&tmp);
    }
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&tmp).map_err(|error| {
        PluginError::new(
            agos_thread::plugin_hooks::PluginErrorKind::OpenFailed,
            format!("open temp file {}: {error}", tmp.display()),
        )
    })?;
    file.write_all(bytes).map_err(|error| {
        let _ = fs::remove_file(&tmp);
        PluginError::new(
            agos_thread::plugin_hooks::PluginErrorKind::OpenFailed,
            format!("write temp file {}: {error}", tmp.display()),
        )
    })?;
    file.sync_all().map_err(|error| {
        let _ = fs::remove_file(&tmp);
        PluginError::new(
            agos_thread::plugin_hooks::PluginErrorKind::OpenFailed,
            format!("sync temp file {}: {error}", tmp.display()),
        )
    })?;
    drop(file);
    if let Ok(meta) = fs::symlink_metadata(path)
        && meta.file_type().is_symlink()
    {
        let _ = fs::remove_file(&tmp);
        return Err(PluginError::new(
            agos_thread::plugin_hooks::PluginErrorKind::OpenFailed,
            format!("refusing to overwrite symlink {}", path.display()),
        ));
    }
    fs::rename(&tmp, path).map_err(|error| {
        let _ = fs::remove_file(&tmp);
        PluginError::new(
            agos_thread::plugin_hooks::PluginErrorKind::OpenFailed,
            format!("rename temp file to {}: {error}", path.display()),
        )
    })?;
    #[cfg(unix)]
    if let Ok(dir) = fs::File::open(parent) {
        let _ = dir.sync_all();
    }
    Ok(())
}

fn validate_path(path: &Path) -> Result<(), PluginError> {
    if path.as_os_str().is_empty() {
        return Err(PluginError::new(
            agos_thread::plugin_hooks::PluginErrorKind::OpenFailed,
            "atomic_write_file path must not be empty",
        ));
    }
    for component in path.components() {
        if matches!(component, Component::ParentDir) {
            return Err(PluginError::new(
                agos_thread::plugin_hooks::PluginErrorKind::Forbidden,
                "atomic_write_file rejects parent traversal",
            ));
        }
    }
    if let Ok(meta) = fs::symlink_metadata(path)
        && meta.file_type().is_symlink()
    {
        return Err(PluginError::new(
            agos_thread::plugin_hooks::PluginErrorKind::Forbidden,
            "atomic_write_file rejects symlink targets",
        ));
    }
    Ok(())
}

#[allow(dead_code)]
fn _path_buf(_path: PathBuf) {}

/// Create and return a per-plugin data directory (0700, traversal/symlink-safe).
pub fn ensure_data_dir(path: &std::path::Path) -> Result<(), PluginError> {
    use std::path::Component;
    for component in path.components() {
        if matches!(component, Component::ParentDir) {
            return Err(PluginError::new(
                PluginErrorKind::Forbidden,
                "plugin data directory rejects parent traversal",
            ));
        }
    }
    if let Ok(meta) = std::fs::symlink_metadata(path)
        && meta.file_type().is_symlink()
    {
        return Err(PluginError::new(
            PluginErrorKind::Forbidden,
            "plugin data directory rejects symlink target",
        ));
    }
    std::fs::create_dir_all(path).map_err(|error| {
        PluginError::new(
            PluginErrorKind::OpenFailed,
            format!("create plugin data directory {}: {error}", path.display()),
        )
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700));
    }
    Ok(())
}
