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

#[test]
fn cli_local_home_plugin_create_list_register_unregister() {
    let home = agos_testkit::TestHome::new();
    let bin = env!("CARGO_BIN_EXE_agos");
    let home_arg = home.path().to_string_lossy().into_owned();
    let create = Command::new(bin)
        .args([
            "--home", &home_arg, "bot", "create", "--name", "local", "--plugin", "memory",
            "--config", "{}",
        ])
        .output()
        .expect("create");
    assert!(
        create.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&create.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&create.stdout).expect("json");
    let bot_id = value["bot"]["bot_id"].as_str().expect("bot id").to_owned();
    let list = Command::new(bin)
        .args(["--home", &home_arg, "bot", "plugin", "list", &bot_id])
        .output()
        .expect("list");
    assert!(
        list.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&list.stderr)
    );
    let plugins: serde_json::Value = serde_json::from_slice(&list.stdout).expect("plugins json");
    assert_eq!(plugins[0]["plugin_id"], "memory");
    let register = Command::new(bin)
        .args([
            "--home", &home_arg, "bot", "plugin", "register", &bot_id, "--plugin", "tools",
        ])
        .output()
        .expect("register");
    assert!(
        register.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&register.stderr)
    );
    let unregister = Command::new(bin)
        .args([
            "--home",
            &home_arg,
            "bot",
            "plugin",
            "unregister",
            &bot_id,
            "--plugin",
            "memory",
        ])
        .output()
        .expect("unregister");
    assert!(
        unregister.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&unregister.stderr)
    );
    let list2 = Command::new(bin)
        .args(["--home", &home_arg, "bot", "plugin", "list", &bot_id])
        .output()
        .expect("list2");
    assert!(list2.status.success());
    let plugins2: serde_json::Value = serde_json::from_slice(&list2.stdout).expect("plugins json");
    let ids: Vec<&str> = plugins2
        .as_array()
        .unwrap()
        .iter()
        .map(|plugin| plugin["plugin_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec!["tools"]);
}
