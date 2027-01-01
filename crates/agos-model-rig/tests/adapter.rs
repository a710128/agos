//! Offline public-API tests for the L2 rig ModelDriver adapter.
//!
//! Spec: docs/architecture/models.md

use agos_model::{
    CancellationToken, ContentBlock, Message, MessageId, MessageSource, ModelDriver,
    ModelErrorKind, ModelEvent, ModelInput, Provenance, ThreadId, Timestamp,
};
use agos_model_rig::{ModelRigConfig, RigModelDriver, RigProvider, build_rig_driver};
use std::time::Duration;

fn user_input(text: &str) -> ModelInput {
    ModelInput::new(vec![Message::new(
        MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c").expect("message id"),
        ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").expect("thread id"),
        MessageSource::User,
        vec![ContentBlock::text(text, Provenance::User)],
        true,
        "dedup",
        Timestamp::from_unix_millis(1),
    )])
}

fn offline_config() -> ModelRigConfig {
    ModelRigConfig::new(RigProvider::OpenAiCompatible, "test-model", "test-key")
        .with_base_url("http://127.0.0.1:9/v1")
}

#[test]
fn inv_mod_1_public_driver_constructs_without_network_and_reports_names() {
    // INV-MOD-1: construction is offline and deterministic; the adapter
    // reports stable neutral driver/model names and can be erased to Arc<dyn>.
    let driver = RigModelDriver::new(offline_config()).expect("driver");
    assert_eq!(driver.driver_name(), "rig");
    assert_eq!(driver.model_name(), "test-model");
    assert_eq!(driver.provider(), RigProvider::OpenAiCompatible);

    let erased = build_rig_driver(offline_config()).expect("erased driver");
    assert_eq!(erased.driver_name(), "rig");
    assert_eq!(erased.model_name(), "test-model");

    for _ in 0..3 {
        let temporary = RigModelDriver::new(offline_config()).expect("driver");
        drop(temporary);
    }
    let after_drop = RigModelDriver::new(offline_config()).expect("driver");
    assert_eq!(after_drop.driver_name(), "rig");
}

#[test]
fn inv_mod_4_public_pre_cancelled_input_stops_before_network() {
    // INV-MOD-4: a pre-cancelled token yields one non-retryable cancelled
    // error and never opens a request.
    let driver = RigModelDriver::new(offline_config()).expect("driver");
    let token = CancellationToken::new();
    token.cancel();
    let mut stream = driver
        .stream(user_input("hello").with_cancellation(token))
        .expect("stream starts");
    match stream.next_event() {
        Some(ModelEvent::Error(error)) => {
            assert_eq!(error.kind(), ModelErrorKind::Cancelled);
            assert!(!error.retryable());
            assert_eq!(error.agos_code(), Some("cancelled"));
        }
        other => panic!("expected cancelled error, got {other:?}"),
    }
    assert_eq!(stream.next_event(), None);
}

#[test]
fn public_config_validation_and_debug_redact_api_key() {
    let secret = "sk-public-secret";
    let config = ModelRigConfig::new(RigProvider::OpenAiCompatible, "test-model", secret)
        .with_base_url("http://127.0.0.1:9/v1")
        .with_timeout(Duration::from_secs(5))
        .with_stream(false);
    let debug = format!("{config:?}");
    assert!(!debug.contains(secret));
    let error = RigModelDriver::new(ModelRigConfig::new(
        RigProvider::OpenAiCompatible,
        "",
        secret,
    ))
    .expect_err("empty model rejected");
    assert!(!error.to_string().contains(secret));
    let missing_base = RigModelDriver::new(ModelRigConfig::new(
        RigProvider::OpenAiCompatible,
        "test-model",
        secret,
    ))
    .expect_err("missing base_url rejected");
    assert!(!missing_base.to_string().contains(secret));
}

#[test]
fn rig_live_smoke_is_explicitly_env_gated() {
    // Real provider smoke test: runs only when AGOS_RIG_LIVE_TEST=1 with
    // AGOS_RIG_LIVE_BASE_URL, AGOS_RIG_LIVE_API_KEY, and AGOS_RIG_LIVE_MODEL.
    if std::env::var("AGOS_RIG_LIVE_TEST").as_deref() != Ok("1") {
        return;
    }
    let base_url = std::env::var("AGOS_RIG_LIVE_BASE_URL").expect("AGOS_RIG_LIVE_BASE_URL");
    let api_key = std::env::var("AGOS_RIG_LIVE_API_KEY").expect("AGOS_RIG_LIVE_API_KEY");
    let model = std::env::var("AGOS_RIG_LIVE_MODEL").expect("AGOS_RIG_LIVE_MODEL");
    let driver = RigModelDriver::new(
        ModelRigConfig::new(RigProvider::OpenAiCompatible, model, api_key)
            .with_base_url(base_url)
            .with_timeout(Duration::from_secs(60)),
    )
    .expect("live config");
    let mut stream = driver
        .stream(user_input("Reply with the single word ok."))
        .expect("live stream");
    let mut text = String::new();
    loop {
        match stream.next_event() {
            Some(ModelEvent::TextDelta { delta }) => text.push_str(&delta),
            Some(ModelEvent::Completed { .. }) => break,
            Some(ModelEvent::ReasoningDelta { .. }) | Some(ModelEvent::ToolCallDelta(_)) => {}
            Some(ModelEvent::Error(error)) => panic!("live model error: {error}"),
            None => panic!("live stream ended without terminal event"),
        }
    }
    assert!(!text.trim().is_empty());
}
