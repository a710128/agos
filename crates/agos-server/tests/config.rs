//! Configuration resolution tests for agos-server.
//!
//! Spec: docs/architecture/kernel.md

use agos_server::{CliArgs, EnvVars, LogLevel, ServerConfig, parse_cli_args};
use agos_testkit::{TempDir, write_file};
use std::path::{Path, PathBuf};

fn script_json() -> &'static str {
    r#"{"name":"cfg-script","steps":[]}"#
}

fn cli(home: Option<&Path>) -> CliArgs {
    CliArgs {
        home: home.map(Path::to_path_buf),
        ..CliArgs::default()
    }
}

#[test]
fn cli_env_config_and_default_precedence_resolve_paths() {
    let temp = TempDir::with_prefix("config-priority");
    let cwd = temp.join("cwd");
    let home = temp.join("home");
    std::fs::create_dir_all(&cwd).expect("cwd");
    std::fs::create_dir_all(home.join("scripts")).expect("scripts");
    write_file(&home.join("scripts/mock.json"), script_json());
    write_file(
        &home.join("config.toml"),
        r#"
socket = "config.sock"
mock_script = "scripts/mock.json"
log_level = "warn"
"#,
    );

    let env = EnvVars::new();
    let config = ServerConfig::resolve(&cli(Some(&home)), &env, &cwd).expect("config");
    assert_eq!(config.home, home);
    assert_eq!(config.config_path, home.join("config.toml"));
    assert_eq!(config.socket, home.join("config.sock"));
    assert_eq!(config.mock_script_path, home.join("scripts/mock.json"));
    assert_eq!(config.log_level, LogLevel::Warn);
    assert_eq!(config.mock_script.name.as_deref(), Some("cfg-script"));

    // CLI socket wins over env and config; relative CLI paths resolve against cwd.
    let env_socket = EnvVars {
        agos_socket: Some(PathBuf::from("env.sock")),
        agos_log_level: Some("debug".to_owned()),
        ..EnvVars::new()
    };
    let mut cli_socket = cli(Some(&home));
    cli_socket.socket = Some(PathBuf::from("cli.sock"));
    let config = ServerConfig::resolve(&cli_socket, &env_socket, &cwd).expect("config");
    assert_eq!(config.socket, cwd.join("cli.sock"));
    assert_eq!(config.log_level, LogLevel::Debug);

    // Env socket wins over config; relative env path resolves against cwd.
    let config = ServerConfig::resolve(&cli(Some(&home)), &env_socket, &cwd).expect("config");
    assert_eq!(config.socket, cwd.join("env.sock"));
    assert_eq!(config.log_level, LogLevel::Debug);

    // Default socket is <home>/run/agos.sock when unset everywhere.
    let home_plain = temp.join("home-plain");
    std::fs::create_dir_all(&home_plain).expect("home plain");
    let script = temp.join("plain-script.json");
    write_file(&script, script_json());
    let env_plain = EnvVars {
        agos_mock_script: Some(script),
        ..EnvVars::new()
    };
    let config = ServerConfig::resolve(&cli(Some(&home_plain)), &env_plain, &cwd).expect("config");
    assert_eq!(config.socket, home_plain.join("run/agos.sock"));
    assert_eq!(config.log_level, LogLevel::Info);
}

#[test]
fn config_missing_default_continues_but_explicit_missing_fails() {
    let temp = TempDir::with_prefix("config-missing");
    let home = temp.join("home");
    std::fs::create_dir_all(&home).expect("home");
    let script = temp.join("mock.json");
    write_file(&script, script_json());
    let mut args = cli(Some(&home));
    args.mock_script = Some(script.clone());
    let config =
        ServerConfig::resolve(&args, &EnvVars::new(), temp.path()).expect("default missing");
    assert_eq!(config.config_path, home.join("config.toml"));
    assert_eq!(config.log_level, LogLevel::Info);

    args.config = Some(temp.join("missing.toml"));
    let error = ServerConfig::resolve(&args, &EnvVars::new(), temp.path())
        .expect_err("explicit missing config must fail");
    assert!(
        error.to_string().contains("config file not found"),
        "{error}"
    );
}

#[test]
fn config_file_relative_mock_script_resolves_against_config_directory() {
    let temp = TempDir::with_prefix("config-rel");
    let cwd = temp.join("cwd");
    std::fs::create_dir_all(&cwd).expect("cwd");
    let config_dir = temp.join("etc");
    write_file(
        &config_dir.join("custom.toml"),
        r#"
socket = "run/custom.sock"
mock_script = "mocks/script.json"
log_level = "info"
"#,
    );
    write_file(&config_dir.join("mocks/script.json"), script_json());
    let home = temp.join("home");
    std::fs::create_dir_all(&home).expect("home");

    let args = CliArgs {
        home: Some(home.clone()),
        socket: None,
        config: Some(PathBuf::from("custom.toml")),
        mock_script: None,
    };
    // --config relative resolves against cwd, pointing at cwd/custom.toml.
    write_file(
        &cwd.join("custom.toml"),
        r#"mock_script = "mocks/script.json""#,
    );
    write_file(&cwd.join("mocks/script.json"), script_json());
    let config = ServerConfig::resolve(&args, &EnvVars::new(), &cwd).expect("config");
    assert_eq!(config.config_path, cwd.join("custom.toml"));
    assert_eq!(config.mock_script_path, cwd.join("mocks/script.json"));
    assert_eq!(config.socket, home.join("run/agos.sock"));

    // Explicit absolute --config resolves mock_script next to that file.
    let args = CliArgs {
        config: Some(config_dir.join("custom.toml")),
        ..args
    };
    let config = ServerConfig::resolve(&args, &EnvVars::new(), &cwd).expect("config");
    assert_eq!(
        config.mock_script_path,
        config_dir.join("mocks/script.json")
    );
    assert_eq!(config.socket, home.join("run/custom.sock"));

    // CLI and env mock_script relative paths resolve against cwd.
    let args = CliArgs {
        mock_script: Some(PathBuf::from("cli-mock.json")),
        ..cli(Some(&home))
    };
    write_file(&cwd.join("cli-mock.json"), script_json());
    let config = ServerConfig::resolve(&args, &EnvVars::new(), &cwd).expect("config");
    assert_eq!(config.mock_script_path, cwd.join("cli-mock.json"));

    let env = EnvVars {
        agos_mock_script: Some(PathBuf::from("env-mock.json")),
        ..EnvVars::new()
    };
    write_file(&cwd.join("env-mock.json"), script_json());
    let config = ServerConfig::resolve(&cli(Some(&home)), &env, &cwd).expect("config");
    assert_eq!(config.mock_script_path, cwd.join("env-mock.json"));
}

#[test]
fn env_home_and_platform_default_follow_precedence() {
    let temp = TempDir::with_prefix("config-home");
    let cwd = temp.join("cwd");
    std::fs::create_dir_all(&cwd).expect("cwd");
    let script = temp.join("mock.json");
    write_file(&script, script_json());
    let platform_home = temp.join("platform");
    let env = EnvVars {
        agos_home: Some(temp.join("env-home")),
        agos_mock_script: Some(script.clone()),
        home_dir: Some(platform_home.clone()),
        ..EnvVars::new()
    };
    let config = ServerConfig::resolve(&CliArgs::default(), &env, &cwd).expect("env home");
    assert_eq!(config.home, temp.join("env-home"));

    let cli_home = temp.join("cli-home");
    let config = ServerConfig::resolve(&cli(Some(&cli_home)), &env, &cwd).expect("cli home");
    assert_eq!(config.home, cli_home);

    let mut env_platform = env.clone();
    env_platform.agos_home = None;
    let config =
        ServerConfig::resolve(&CliArgs::default(), &env_platform, &cwd).expect("platform home");
    #[cfg(target_os = "macos")]
    assert_eq!(
        config.home,
        platform_home.join("Library/Application Support/agos")
    );
    #[cfg(not(target_os = "macos"))]
    assert_eq!(config.home, platform_home.join(".local/state/agos"));
}

#[test]
fn invalid_config_and_mock_scripts_fail_with_clear_errors() {
    let temp = TempDir::with_prefix("config-invalid");
    let home = temp.join("home");
    std::fs::create_dir_all(&home).expect("home");
    let script = temp.join("mock.json");
    write_file(&script, script_json());

    write_file(&home.join("bad.toml"), "socket = [");
    let mut args = cli(Some(&home));
    args.config = Some(home.join("bad.toml"));
    args.mock_script = Some(script.clone());
    let error = ServerConfig::resolve(&args, &EnvVars::new(), temp.path()).expect_err("bad toml");
    assert!(error.to_string().contains("invalid config file"), "{error}");

    write_file(
        &home.join("unknown.toml"),
        "socket = \"a\"\nunknown = \"b\"\n",
    );
    args.config = Some(home.join("unknown.toml"));
    let error =
        ServerConfig::resolve(&args, &EnvVars::new(), temp.path()).expect_err("unknown key");
    assert!(error.to_string().contains("unknown key"), "{error}");

    write_file(&home.join("level.toml"), "log_level = \"trace\"\n");
    args.config = Some(home.join("level.toml"));
    let error =
        ServerConfig::resolve(&args, &EnvVars::new(), temp.path()).expect_err("invalid level");
    assert!(error.to_string().contains("invalid log_level"), "{error}");

    args.config = None;
    let env_bad_level = EnvVars {
        agos_log_level: Some("verbose".to_owned()),
        ..EnvVars::new()
    };
    let error =
        ServerConfig::resolve(&args, &env_bad_level, temp.path()).expect_err("invalid env level");
    assert!(error.to_string().contains("AGOS_LOG_LEVEL"), "{error}");

    // Missing mock script file.
    let mut missing = args.clone();
    missing.mock_script = Some(temp.join("does-not-exist.json"));
    let error =
        ServerConfig::resolve(&missing, &EnvVars::new(), temp.path()).expect_err("missing script");
    assert!(
        error.to_string().contains("failed to read mock script"),
        "{error}"
    );

    // Invalid JSON.
    let bad_json = temp.join("bad.json");
    write_file(&bad_json, "{not json");
    missing.mock_script = Some(bad_json);
    let error =
        ServerConfig::resolve(&missing, &EnvVars::new(), temp.path()).expect_err("bad json");
    assert!(error.to_string().contains("invalid mock script"), "{error}");

    // Contract violation: unknown field / missing finish_reason.
    let bad_contract = temp.join("bad-contract.json");
    write_file(
        &bad_contract,
        r#"{"steps":[{"text_chunks":["x"],"finish_reason":"stop","unexpected":true}]}"#,
    );
    missing.mock_script = Some(bad_contract);
    let error =
        ServerConfig::resolve(&missing, &EnvVars::new(), temp.path()).expect_err("bad contract");
    assert!(error.to_string().contains("invalid mock script"), "{error}");

    // No mock script configured anywhere.
    let no_script = cli(Some(&home));
    let error = ServerConfig::resolve(&no_script, &EnvVars::new(), temp.path())
        .expect_err("missing mock script setting");
    assert!(
        error.to_string().contains("mock_script is required"),
        "{error}"
    );
}

#[test]
fn cli_parser_accepts_flag_forms_and_rejects_bad_arguments() {
    let parsed = parse_cli_args([
        "--home",
        "/tmp/h",
        "--socket=/tmp/s.sock",
        "--config",
        "c.toml",
        "--mock-script=/tmp/m.json",
    ])
    .expect("parse");
    assert_eq!(parsed.home.as_deref(), Some(Path::new("/tmp/h")));
    assert_eq!(parsed.socket.as_deref(), Some(Path::new("/tmp/s.sock")));
    assert_eq!(parsed.config.as_deref(), Some(Path::new("c.toml")));
    assert_eq!(
        parsed.mock_script.as_deref(),
        Some(Path::new("/tmp/m.json"))
    );

    assert!(parse_cli_args(["--unknown"]).is_err());
    assert!(parse_cli_args(["--home"]).is_err());
    assert!(parse_cli_args(["--home", ""]).is_err());
    assert!(parse_cli_args(["positional"]).is_err());
}
