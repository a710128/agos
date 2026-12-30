//! Offline public-API integration tests for the L2 rig ModelDriver adapter.
//!
//! Spec: docs/architecture/models.md

use agos_model::{
    CancellationToken, ContentBlock, Message, MessageId, MessageSource, ModelDriver,
    ModelErrorKind, ModelEvent, ModelInput, Provenance, ThreadId, Timestamp,
};
use agos_model_rig::{RigModelConfig, RigModelDriver, RigProvider};

const PROMPT: &str = "hello";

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

#[test]
fn inv_model_1_inv_repo_4_inv_repo_10_rig_driver_is_constructible_offline() {
    // INV-MODEL-1, INV-REPO-4, INV-REPO-10: the adapter is constructible per
    // provider/model/base_url/api_key without network I/O, reports neutral
    // driver/model names, and keeps rig types inside agos-model-rig.
    for (provider, base_url) in [
        (RigProvider::OpenAi, None),
        (RigProvider::OpenAiCompatible, Some("http://127.0.0.1:9/v1")),
        (RigProvider::Anthropic, Some("http://127.0.0.1:9")),
        (RigProvider::Gemini, Some("http://127.0.0.1:9")),
    ] {
        let mut config = RigModelConfig::new(provider, "test-model", "test-key");
        if let Some(base_url) = base_url {
            config = config.with_base_url(base_url);
        }
        let driver = RigModelDriver::new(config).expect("config is valid");
        assert_eq!(driver.driver_name(), "rig");
        assert_eq!(driver.model_name(), "test-model");
        assert_eq!(driver.provider(), provider);
        assert_eq!(RigProvider::parse(provider.as_str()), Some(provider));
    }
    assert!(RigProvider::parse("unknown").is_none());
    assert!(RigModelDriver::new(RigModelConfig::new(RigProvider::OpenAi, "", "k")).is_err());
    assert!(RigModelDriver::new(RigModelConfig::new(RigProvider::OpenAi, "m", "")).is_err());
    assert!(
        RigModelDriver::new(RigModelConfig::new(RigProvider::OpenAiCompatible, "m", "k")).is_err()
    );
}

#[test]
fn inv_model_5_pre_cancelled_stream_returns_cancelled_error_without_network() {
    // INV-MODEL-1, INV-MODEL-5: a pre-cancelled input yields one neutral
    // non-retryable cancelled error and never touches the network.
    let driver = RigModelDriver::new(
        RigModelConfig::new(RigProvider::OpenAiCompatible, "test-model", "test-key")
            .with_base_url("http://127.0.0.1:9/v1"),
    )
    .expect("config");
    let token = CancellationToken::new();
    token.cancel();
    let mut stream = driver
        .stream(user_input(PROMPT).with_cancellation(token))
        .expect("cancelled stream starts");
    match stream.next_event() {
        Some(ModelEvent::Error(error)) => {
            assert_eq!(error.kind(), ModelErrorKind::Cancelled);
            assert!(!error.retryable());
            assert_eq!(error.agos_code(), None);
        }
        other => panic!("expected cancelled error, got {other:?}"),
    }
    assert_eq!(stream.next_event(), None);
}
