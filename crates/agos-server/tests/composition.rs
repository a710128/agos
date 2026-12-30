//! L2 composition-root construction and ModelDriver injection tests.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/models.md

mod common;

use agos_client::{BotCreateParams, Client, ThreadCreateParams, ThreadGetParams};
use agos_model::MockScript;
use agos_server::{ModelDriverConfig, RigModelConfig, RigProvider, Server, build_model_driver};
use agos_testkit::{TempDir, mock_response_script, thread_send_params, wait_until};
use common::{config_for, test_ports};
use std::time::Duration;

fn connect(server: &Server) -> Client {
    Client::connect(server.socket_path()).expect("connect client")
}

#[test]
fn inv_model_1_inv_repo_10_composition_root_constructs_and_injects_drivers() {
    // INV-MODEL-1, INV-REPO-10, INV-KERNEL-4: the L2 server composition root
    // constructs both Mock and rig-backed neutral ModelDriver values and
    // injects them through the same kernel public KernelConfig -> ThreadDeps
    // path; Rig construction/startup is offline and real provider networking
    // remains M4.
    let rig = build_model_driver(ModelDriverConfig::Rig(
        RigModelConfig::new(RigProvider::OpenAiCompatible, "test-model", "test-key")
            .with_base_url("http://127.0.0.1:9/v1"),
    ))
    .expect("rig driver constructs without network");
    assert_eq!(rig.driver_name(), "rig");
    assert_eq!(rig.model_name(), "test-model");
    assert_eq!(
        build_model_driver(ModelDriverConfig::Rig(RigModelConfig::new(
            RigProvider::OpenAiCompatible,
            "test-model",
            "test-key",
        )))
        .err()
        .expect("missing base_url rejected")
        .to_string(),
        "openai_compatible provider requires a non-empty base_url"
    );
    assert_eq!(
        build_model_driver(ModelDriverConfig::Rig(RigModelConfig::new(
            RigProvider::OpenAi,
            "test-model",
            "",
        )))
        .err()
        .expect("missing api_key rejected")
        .to_string(),
        "rig api_key must not be empty"
    );

    // Starting the server with the rig driver injected succeeds without any
    // network request; bot/thread creation needs no model call.
    let rig_temp = TempDir::with_prefix("composition-rig");
    let rig_home = rig_temp.join("home");
    let (_rig_script, rig_config) =
        config_for(&rig_home, &mock_response_script("config-rig", &["unused"]));
    let rig_server = Server::start_with_ports(rig_config, test_ports().with_model_driver(rig))
        .expect("start server with injected rig driver");
    let rig_client = connect(&rig_server);
    let bot = rig_client
        .bot_create(&BotCreateParams {
            priority: None,
            name: Some("rig-injected".to_owned()),
        })
        .expect("bot.create")
        .bot;
    rig_client
        .thread_create(&ThreadCreateParams {
            bot_id: bot.id,
            title: Some("main".to_owned()),
        })
        .expect("thread.create");
    drop(rig_client);
    drop(rig_server);

    // Injected Mock driver overrides the server's config-selected script,
    // proving the composition-root driver reaches the kernel and Thread lanes.
    let mock_temp = TempDir::with_prefix("composition-mock");
    let mock_home = mock_temp.join("home");
    let (_script_guard, config) = config_for(
        &mock_home,
        &mock_response_script("config-script", &["config reply"]),
    );
    let injected_script = MockScript::from_json_str(
        r#"{"name":"injected-script","steps":[{"text_chunks":["injected reply"],"finish_reason":"stop"}]}"#,
    )
    .expect("injected script parses");
    let injected = build_model_driver(ModelDriverConfig::Mock {
        script: injected_script,
    })
    .expect("mock driver constructs");
    let server = Server::start_with_ports(config, test_ports().with_model_driver(injected))
        .expect("start server with injected mock driver");
    let client = connect(&server);
    let bot = client
        .bot_create(&BotCreateParams {
            priority: None,
            name: Some("mock-injected".to_owned()),
        })
        .expect("bot.create")
        .bot;
    let thread = client
        .thread_create(&ThreadCreateParams {
            bot_id: bot.id,
            title: Some("main".to_owned()),
        })
        .expect("thread.create")
        .thread;
    client
        .thread_send(&thread_send_params(&thread.id, "hello", Some(true), None))
        .expect("thread.send");
    wait_until(
        Duration::from_secs(5),
        "injected mock reply persisted",
        || {
            client
                .thread_get(&ThreadGetParams {
                    thread_id: thread.id.clone(),
                })
                .map(|result| {
                    result.messages.iter().any(|message| {
                        message.content.iter().any(|block| {
                            matches!(block, agos_client::ContentBlockDto::Text { text, .. } if text == "injected reply")
                        })
                    })
                })
                .unwrap_or(false)
        },
    );
    drop(client);
    drop(server);
}
