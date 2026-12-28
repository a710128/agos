//! Workspace boundary checks touching the storage crate.
//!
//! Spec: docs/architecture/repository.md

use std::fs;
use std::path::Path;

#[test]
fn inv_repo_1_single_virtual_workspace_and_single_lockfile() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root");
    let root_manifest = fs::read_to_string(root.join("Cargo.toml")).expect("root manifest");
    assert!(root_manifest.contains("members = [\"crates/*\", \"xtask\"]"));
    assert!(root.join("Cargo.lock").is_file());
    assert!(
        !Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("Cargo.lock")
            .exists()
    );
    let nested_workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("Cargo.toml")
        .is_file();
    assert!(nested_workspace);
    let crate_manifest =
        fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml"))
            .expect("storage manifest");
    assert!(!crate_manifest.contains("[workspace]"));
}

#[test]
fn inv_repo_5_workspace_crates_are_not_publishable() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root");
    let root_manifest = fs::read_to_string(root.join("Cargo.toml")).expect("root manifest");
    assert!(root_manifest.contains("publish = false"));
    let storage_manifest =
        fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml"))
            .expect("storage manifest");
    assert!(storage_manifest.contains("publish.workspace = true"));
}
