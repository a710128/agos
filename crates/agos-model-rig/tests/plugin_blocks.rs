//! Offline rig projection/cache tests for generic Plugin blocks.

use agos_model::*;
use agos_model_rig::{CacheDiffLayer, RigProvider, match_cache_prefix, provider_cache_prefix};
use serde_json::Value;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

fn next_message_id() -> MessageId {
    let n = NEXT_ID.fetch_add(1, Ordering::SeqCst);
    MessageId::parse(format!("msg_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("message id")
}

fn thread_id() -> ThreadId {
    ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").expect("thread")
}

fn user_message(text: &str) -> Message {
    Message::new(
        next_message_id(),
        thread_id(),
        MessageSource::User,
        vec![ContentBlock::text(text, Provenance::User)],
        true,
        text,
        Timestamp::from_unix_millis(1),
    )
}

fn plugin_payload(body: &str) -> PluginBlockPayload {
    PluginBlockPayload::new("probe", "probe.notice", body, None).expect("plugin payload")
}

fn plugin_message(payload: PluginBlockPayload) -> Message {
    let block = SpecialBlock::new(
        SpecialPayload::Plugin(payload.clone()),
        Provenance::Plugin {
            plugin_id: payload.plugin_id.clone(),
        },
    )
    .expect("plugin block");
    Message::from_parts(
        next_message_id(),
        thread_id(),
        MessageSource::Plugin {
            plugin_id: payload.plugin_id,
        },
        Some(ItemType::Synthetic),
        vec![ContentBlock::Special(block)],
        false,
        "plugin",
        None,
        Timestamp::from_unix_millis(2),
    )
}

#[test]
fn inv_plg_8_inv_mod_1_plugin_block_projects_as_user_content_and_preserves_prefix_lcp() {
    // INV-PLG-8 / INV-MOD-1 / INV-MOD-5: Plugin blocks serialize as user-role
    // provider content with derived marker exactly once, data omitted, and
    // appending a new Plugin block preserves the old prefix LCP.
    let first_plugin = plugin_payload("plugin visible body");
    let base_messages = vec![user_message("hello"), plugin_message(first_plugin.clone())];
    let base_input = ModelInput::new(base_messages.clone());
    let base_prefix = provider_cache_prefix(RigProvider::OpenAiCompatible, "model", &base_input)
        .expect("base prefix");
    assert_eq!(base_prefix.messages.len(), 2);
    let plugin_bytes = String::from_utf8_lossy(&base_prefix.messages[1]).to_string();
    assert_eq!(
        plugin_bytes
            .matches("<agos_plugin_probe.probe.notice.v1>")
            .count(),
        1
    );
    assert!(plugin_bytes.contains("<agos_plugin_probe.probe.notice.v1>"));
    assert!(plugin_bytes.contains("plugin visible body"));
    let plugin_json: Value = serde_json::from_slice(&base_prefix.messages[1]).unwrap();
    assert!(plugin_json.to_string().contains("user"));

    let appended = plugin_payload("second plugin body");
    let mut new_messages = base_messages;
    new_messages.push(plugin_message(appended));
    let new_input = ModelInput::new(new_messages);
    let new_prefix = provider_cache_prefix(RigProvider::OpenAiCompatible, "model", &new_input)
        .expect("new prefix");
    assert_eq!(new_prefix.messages.len(), 3);
    assert_eq!(&new_prefix.messages[..2], &base_prefix.messages[..2]);
    let matched = match_cache_prefix(&base_prefix, &new_prefix);
    assert_eq!(matched.matched_prefix_bytes, base_prefix.total_bytes());
    assert_eq!(matched.first_diff_layer, CacheDiffLayer::Messages);
    assert_eq!(matched.first_diff_segment, Some(2));

    // Changing plugin body changes the message segment.
    let changed = ModelInput::new(vec![
        user_message("hello"),
        plugin_message(plugin_payload("different plugin body")),
    ]);
    let changed_prefix =
        provider_cache_prefix(RigProvider::OpenAiCompatible, "model", &changed).expect("changed");
    let diff = match_cache_prefix(&base_prefix, &changed_prefix);
    assert_eq!(diff.first_diff_layer, CacheDiffLayer::Messages);
    assert_eq!(diff.first_diff_segment, Some(1));
}

#[test]
fn inv_plg_8_inv_mod_6_unknown_plugin_old_block_projects_and_invalid_envelope_is_invalid_input() {
    // INV-PLG-8 / INV-MOD-6: unknown/disabled plugin old blocks render body
    // generically; malformed Plugin envelopes fail as non-retryable invalid_input.
    let unknown = PluginBlockPayload::new("retired", "retired.future.kind", "kept body", None)
        .expect("unknown plugin payload");
    let input = ModelInput::new(vec![user_message("hello"), plugin_message(unknown)]);
    let prefix = provider_cache_prefix(RigProvider::OpenAiCompatible, "model", &input)
        .expect("unknown plugin block projects");
    let plugin_bytes = String::from_utf8_lossy(&prefix.messages[1]).to_string();
    assert!(plugin_bytes.contains("<agos_plugin_retired.retired.future.kind.v1>"));
    assert!(plugin_bytes.contains("kept body"));

    // Invalid envelope: wrong marker in a otherwise well-formed Message.
    let payload = plugin_payload("body");
    let valid = Message::from_parts(
        next_message_id(),
        thread_id(),
        MessageSource::Plugin {
            plugin_id: "probe".to_owned(),
        },
        Some(ItemType::Synthetic),
        vec![ContentBlock::Special(
            SpecialBlock::new(
                SpecialPayload::Plugin(payload.clone()),
                Provenance::Plugin {
                    plugin_id: "probe".to_owned(),
                },
            )
            .expect("valid block"),
        )],
        false,
        "bad",
        None,
        Timestamp::from_unix_millis(1),
    );
    let mut bad_marker = valid.clone();
    if let [ContentBlock::Special(block)] = bad_marker.content.as_mut_slice() {
        block.marker = "<agos_plugin_wrong.marker.v1>".to_owned();
    }
    let error = provider_cache_prefix(
        RigProvider::OpenAiCompatible,
        "model",
        &ModelInput::new(vec![bad_marker]),
    )
    .expect_err("bad marker rejected");
    assert_eq!(error.kind(), ModelErrorKind::Driver);
    assert_eq!(error.agos_code(), Some("invalid_input"));
    assert!(!error.retryable());

    // Source/provenance mismatch rejected.
    let mut bad_source = valid.clone();
    bad_source.source = MessageSource::System;
    let error = provider_cache_prefix(
        RigProvider::OpenAiCompatible,
        "model",
        &ModelInput::new(vec![bad_source]),
    )
    .expect_err("bad source rejected");
    assert_eq!(error.agos_code(), Some("invalid_input"));
    assert!(!error.retryable());

    // Raw empty/injected body rejected before provider conversion.
    for body in ["", "   ", "<agos_plugin_probe.probe.notice.v1> x"] {
        let raw = PluginBlockPayload {
            plugin_id: "probe".to_owned(),
            plugin_kind: "probe.notice".to_owned(),
            body: body.to_owned(),
            data: None,
        };
        let mut message = valid.clone();
        if let [ContentBlock::Special(block)] = message.content.as_mut_slice() {
            block.payload = SpecialPayload::Plugin(raw);
            block.marker = "<agos_plugin_probe.probe.notice.v1>".to_owned();
        }
        let error = provider_cache_prefix(
            RigProvider::OpenAiCompatible,
            "model",
            &ModelInput::new(vec![message]),
        )
        .expect_err("invalid body rejected");
        assert_eq!(error.agos_code(), Some("invalid_input"));
        assert!(!error.retryable());
    }
}
