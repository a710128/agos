#![allow(missing_docs)]
mod common;

use agos_bot::memory::config::MemoryConfig;
use agos_cli::Client;
use agos_protocol::ThreadGetParams;
use agos_server::Server;
use agos_server::config::{ModelKind, ServerConfig};
use agos_testkit::{TestHome, mock_script_json, wait_for_socket};
use serde_json::json;
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(5);

#[test]
fn e2e_config_strict_parsing_unknown_and_invalid_values() {
    let valid = r#"
home = "/tmp/agos-test-home"
[socket]
mode = "0600"
[models.main]
kind = "mock"
[scheduler]
max_concurrent_requests = 4
max_queued_turns = 8
retry_max_attempts = 5
pool_workers = 2
pool_queue_capacity = 16
[[scheduler.pools]]
driver = "mock"
model = "*"
limit = 1
[tools]
max_terminal_jobs = 10
max_notifications = 20
max_terminal_subagents = 30
[memory]
enabled = false
collector_max_corrections = 1
change_block_detail_max_entries = 16
change_block_file_list_max_pages = 8
change_block_max_bytes = 4096
change_block_summary_max_chars = 120
[server]
outbound_queue_capacity = 8
max_connections = 4
shutdown_timeout_ms = 1000
"#;
    let config = ServerConfig::from_toml_str(valid).expect("valid config");
    assert_eq!(config.scheduler.max_concurrent_requests, 4);
    assert_eq!(config.scheduler.max_queued_turns, 8);
    assert_eq!(config.scheduler.retry_max_attempts, 5);
    assert_eq!(config.scheduler.pools.len(), 1);
    assert_eq!(config.scheduler.pools[0].limit, 1);
    assert_eq!(config.tools.max_terminal_jobs, 10);
    assert!(!config.memory.enabled);
    assert_eq!(config.memory.config.collector_max_corrections, 1);
    assert_eq!(config.memory.config.change_block_detail_max_entries, 16);
    assert_eq!(config.memory.config.change_block_file_list_max_pages, 8);
    assert_eq!(config.memory.config.change_block_max_bytes, 4096);
    assert_eq!(config.memory.config.change_block_summary_max_chars, 120);
    assert_eq!(config.server.outbound_queue_capacity, 8);
    assert_eq!(config.server.max_connections, Some(4));
    assert_eq!(config.socket.mode, 0o600);
    assert_eq!(config.models.main.kind, ModelKind::Mock);

    let example =
        std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/agos.example.toml"))
            .expect("read example");
    let example_config = ServerConfig::from_toml_str(&example).expect("example config parses");
    assert_eq!(example_config.memory.config, MemoryConfig::default());

    for (label, text) in [
        ("missing home", "[socket]\nmode = \"0600\"\n"),
        ("empty home", "home = \"\"\n"),
        ("unknown top field", "home = \"/tmp/x\"\nunknown = 1\n"),
        (
            "unknown nested field",
            "home = \"/tmp/x\"\n[scheduler]\nnope = 1\n",
        ),
        (
            "unknown endpoint field",
            "home = \"/tmp/x\"\n[models.main]\nkind = \"mock\"\nkey = \"v\"\n",
        ),
        ("bad mode", "home = \"/tmp/x\"\n[socket]\nmode = \"9999\"\n"),
        (
            "bad kind",
            "home = \"/tmp/x\"\n[models.main]\nkind = \"other\"\n",
        ),
        (
            "mock rig fields",
            "home = \"/tmp/x\"\n[models.main]\nkind = \"mock\"\nmodel = \"m\"\n",
        ),
        (
            "rig missing key source",
            "home = \"/tmp/x\"\n[models.main]\nkind = \"rig\"\nmodel = \"m\"\n",
        ),
        (
            "rig both key sources",
            "home = \"/tmp/x\"\n[models.main]\nkind = \"rig\"\nmodel = \"m\"\napi_key_env = \"E\"\napi_key_file = \"/tmp/k\"\n",
        ),
        (
            "rig unknown provider",
            "home = \"/tmp/x\"\n[models.main]\nkind = \"rig\"\nprovider = \"nope\"\nmodel = \"m\"\napi_key_env = \"E\"\n",
        ),
        (
            "rig zero timeout",
            "home = \"/tmp/x\"\n[models.main]\nkind = \"rig\"\nmodel = \"m\"\napi_key_env = \"E\"\ntimeout_ms = 0\n",
        ),
        (
            "zero max_queued_turns",
            "home = \"/tmp/x\"\n[scheduler]\nmax_queued_turns = 0\n",
        ),
        (
            "zero retry attempts",
            "home = \"/tmp/x\"\n[scheduler]\nretry_max_attempts = 0\n",
        ),
        (
            "too many retries",
            "home = \"/tmp/x\"\n[scheduler]\nretry_max_attempts = 11\n",
        ),
        (
            "zero pool workers",
            "home = \"/tmp/x\"\n[scheduler]\npool_workers = 0\n",
        ),
        (
            "empty pool driver",
            "home = \"/tmp/x\"\n[[scheduler.pools]]\ndriver = \"\"\nmodel = \"*\"\n",
        ),
        (
            "zero retention",
            "home = \"/tmp/x\"\n[tools]\nmax_notifications = 0\n",
        ),
        (
            "bad memory concurrency",
            "home = \"/tmp/x\"\n[memory]\ncollector_concurrency = 2\n",
        ),
        (
            "zero change detail entries",
            "home = \"/tmp/x\"\n[memory]\nchange_block_detail_max_entries = 0\n",
        ),
        (
            "zero change file pages",
            "home = \"/tmp/x\"\n[memory]\nchange_block_file_list_max_pages = 0\n",
        ),
        (
            "zero change bytes",
            "home = \"/tmp/x\"\n[memory]\nchange_block_max_bytes = 0\n",
        ),
        (
            "zero change summary chars",
            "home = \"/tmp/x\"\n[memory]\nchange_block_summary_max_chars = 0\n",
        ),
        (
            "zero outbound queue",
            "home = \"/tmp/x\"\n[server]\noutbound_queue_capacity = 0\n",
        ),
        (
            "zero shutdown timeout",
            "home = \"/tmp/x\"\n[server]\nshutdown_timeout_ms = 0\n",
        ),
    ] {
        assert!(
            ServerConfig::from_toml_str(text).is_err(),
            "config case {label:?} must be rejected"
        );
    }
}

#[test]
fn e2e_config_mock_script_driver_runs_real_server() {
    let home = TestHome::new();
    let script_path = home.write_file(
        "mock-script.json",
        &mock_script_json(json!([
            {"text_chunks": ["from-config-mock"], "finish_reason": "stop"}
        ])),
    );
    let config_path = home.write_file(
        "config.toml",
        &format!(
            "home = {:?}\n[models.main]\nkind = \"mock\"\nscript_file = {:?}\n[memory]\nenabled = false\n",
            home.path().display().to_string(),
            script_path.display().to_string()
        ),
    );
    let config = ServerConfig::from_file(&config_path).expect("load config");
    let server = Server::start(config).expect("start config server");
    assert!(wait_for_socket(server.socket_path(), TIMEOUT));
    let client = Client::connect(server.socket_path()).expect("connect");
    let bot = client
        .bot_create(
            &agos_protocol::BotCreateParams {
                name: None,
                priority: None,
            },
            Some(TIMEOUT),
        )
        .unwrap()
        .bot;
    let thread = client
        .thread_create(
            &agos_protocol::ThreadCreateParams {
                bot_id: bot.bot_id.clone(),
                title: None,
                priority: None,
            },
            Some(TIMEOUT),
        )
        .unwrap()
        .thread;
    client
        .send_text(&thread.thread_id, "hello", None, None, None, Some(TIMEOUT))
        .unwrap();
    assert!(agos_testkit::wait_until(TIMEOUT, || {
        let Ok(result) = client.thread_get(
            &ThreadGetParams {
                thread_id: thread.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        ) else {
            return false;
        };
        result.messages.iter().any(|message| {
            message
                .content
                .iter()
                .any(|block| block.text_content() == Some("from-config-mock"))
        })
    }));
    server.shutdown().unwrap();
}

#[test]
fn e2e_config_rig_key_redaction_and_env_resolution() {
    let home = TestHome::new();
    let secret = "super-secret-rig-key-value";
    // Missing env variable is an explicit construction failure naming the variable, not a silent Mock fallback.
    let missing = ServerConfig::from_toml_str(&format!(
        "home = {:?}\n[models.main]\nkind = \"rig\"\nprovider = \"openai_compatible\"\nmodel = \"m\"\nbase_url = \"https://example.invalid/v1\"\napi_key_env = \"{}\"\n[memory]\nenabled = false\n",
        home.path().display().to_string(),
        "AGOS_TEST_RIG_KEY_ABSENT"
    ))
    .unwrap();
    assert!(format!("{missing:?}").find(secret).is_none());
    let error = Server::start(missing)
        .err()
        .expect("missing key env must fail");
    let text = error.to_string();
    assert!(text.contains("api_key_env"), "error: {text}");
    assert!(text.contains("AGOS_TEST_RIG_KEY_ABSENT"));

    // Key file is resolved; invalid base_url fails rig validation without printing the key.
    let key_path = home.write_file("model.key", secret);
    let bad = ServerConfig::from_toml_str(&format!(
        "home = {:?}\n[models.main]\nkind = \"rig\"\nprovider = \"openai_compatible\"\nmodel = \"m\"\nbase_url = \"not-a-url\"\napi_key_file = {:?}\n[memory]\nenabled = false\n",
        home.path().display().to_string(),
        key_path.display().to_string()
    ))
    .unwrap();
    let error = Server::start(bad)
        .err()
        .expect("invalid base_url must fail");
    let text = error.to_string();
    assert!(!text.contains(secret), "secret leaked into error: {text}");
    assert!(format!("{:?}", error).find(secret).is_none());

    // Valid existing env key constructs the rig driver offline (no network request at construction).
    let ok = ServerConfig::from_toml_str(&format!(
        "home = {:?}\n[models.main]\nkind = \"rig\"\nprovider = \"openai_compatible\"\nmodel = \"m\"\nbase_url = \"https://example.invalid/v1\"\napi_key_env = \"PATH\"\n[memory]\nenabled = false\n",
        home.path().display().to_string()
    ))
    .unwrap();
    let server = Server::start(ok).expect("rig driver construction is offline");
    assert!(!format!("{:?}", server.tools()).contains(secret));
    server.shutdown().unwrap();
}

#[test]
fn e2e_config_plugin_defaults_validate_known_factories_and_secret_config() {
    let home = TestHome::new();
    let valid = format!(
        "home = {:?}\n[memory]\nenabled = true\n[plugins.defaults.memory]\nconfig = {{}}\n",
        home.path().display().to_string()
    );
    let config = ServerConfig::from_toml_str(&valid).expect("valid plugin defaults");
    assert!(config.plugins.defaults.contains_key("memory"));
    let server = Server::start(config).expect("start from plugin defaults");
    server.shutdown().unwrap();

    let unknown = format!(
        "home = {:?}\n[memory]\nenabled = true\n[plugins.defaults.memory]\nconfig = {{}}\n[plugins.defaults.unknown]\nconfig = {{}}\n",
        home.path().display().to_string()
    );
    let config = ServerConfig::from_toml_str(&unknown).expect("parses before factory check");
    let error = Server::start(config)
        .err()
        .expect("unknown factory rejected");
    assert!(
        error
            .to_string()
            .contains("unknown compiled plugin factory"),
        "{error}"
    );

    let secret = format!(
        "home = {:?}\n[memory]\nenabled = true\n[plugins.defaults.memory.config]\napi_key = \"x\"\n",
        home.path().display().to_string()
    );
    let error = ServerConfig::from_toml_str(&secret).expect_err("secret rejected");
    assert!(error.to_string().contains("secret"), "{error}");
}
