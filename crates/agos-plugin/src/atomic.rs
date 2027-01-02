//! Optional atomic file write helper for plugin business data stores.

use crate::{PluginError, PluginErrorKind};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Component, Path};
use std::sync::atomic::{AtomicU64, Ordering};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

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
    let nonce = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!(".{file_name}.{}.{nonce}.tmp", std::process::id()));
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
    let mut ancestor = Some(path);
    for _ in 0..4 {
        let Some(current) = ancestor else {
            break;
        };
        if matches!(
            current.components().next_back(),
            Some(Component::RootDir | Component::Prefix(_) | Component::CurDir)
        ) {
            break;
        }
        if let Ok(meta) = std::fs::symlink_metadata(current)
            && meta.file_type().is_symlink()
        {
            return Err(PluginError::new(
                PluginErrorKind::Forbidden,
                format!(
                    "plugin data directory rejects symlink path {}",
                    current.display()
                ),
            ));
        }
        ancestor = current.parent();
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "agos-plugin-atomic-{}-{}-{}",
            tag,
            std::process::id(),
            TEMP_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn atomic_write_concurrent_same_target_uses_unique_temp_files() {
        let dir = temp_dir("concurrent");
        let target = dir.join("data.json");
        let mut handles = Vec::new();
        for index in 0..8 {
            let target = target.clone();
            handles.push(std::thread::spawn(move || {
                atomic_write_file(&target, format!("payload-{index}").as_bytes()).unwrap();
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
        let text = fs::read_to_string(&target).unwrap();
        assert!(text.starts_with("payload-"));
        let leftovers: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "temp files left: {leftovers:?}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn atomic_path_helpers_reject_symlinks_and_traversal_and_set_0700() {
        let dir = temp_dir("symlink");
        let real = dir.join("real");
        fs::create_dir_all(&real).unwrap();
        let link = dir.join("link");
        #[cfg(unix)]
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let target = dir.join("target");
        atomic_write_file(&target, b"ok").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&target, dir.join("target-link")).unwrap();
        assert!(atomic_write_file(dir.join("target-link"), b"bad").is_err());
        assert!(atomic_write_file(dir.join("x").join("..").join("y"), b"bad").is_err());
        assert!(ensure_data_dir(&dir.join("link").join("nested")).is_err());
        let data = dir.join("data");
        ensure_data_dir(&data).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&data).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o700);
        }
        let _ = fs::remove_dir_all(&dir);
    }
}
