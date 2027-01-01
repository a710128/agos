//! CLI binary smoke tests for help/version and usage exit codes.

use std::process::Command;

#[test]
fn cli_binary_help_version_and_usage_exit_codes() {
    let bin = env!("CARGO_BIN_EXE_agos");
    let help = Command::new(bin).arg("--help").output().expect("help");
    assert!(help.status.success());
    let stdout = String::from_utf8_lossy(&help.stdout);
    assert!(stdout.contains("thread subscribe"));
    let version = Command::new(bin)
        .arg("--version")
        .output()
        .expect("version");
    assert!(version.status.success());
    assert!(String::from_utf8_lossy(&version.stdout).contains("agos "));
    let missing = Command::new(bin).arg("bot").output().expect("usage");
    assert_eq!(missing.status.code(), Some(2));
    let unknown = Command::new(bin).arg("--nope").output().expect("unknown");
    assert_eq!(unknown.status.code(), Some(2));
}
