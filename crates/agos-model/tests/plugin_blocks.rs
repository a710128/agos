//! Model projection tests for generic Plugin blocks (INV-MOD-1/3/5/6, INV-PLG-8).

use agos_domain::*;
use agos_model::*;
use serde_json::json;

fn plugin_payload(body: &str, data: Option<JsonValue>) -> PluginBlockPayload {
    PluginBlockPayload::new("probe", "probe.notice", body, data).expect("plugin payload")
}

fn plugin_block(payload: PluginBlockPayload) -> SpecialBlock {
    SpecialBlock::new(
        SpecialPayload::Plugin(payload.clone()),
        Provenance::Plugin {
            plugin_id: payload.plugin_id.clone(),
        },
    )
    .expect("plugin block")
}

fn plugin_message(id: &str, payload: PluginBlockPayload, created_at: u64) -> Message {
    Message::from_parts(
        MessageId::parse(format!("msg_{id}")).unwrap(),
        ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").unwrap(),
        MessageSource::Plugin {
            plugin_id: payload.plugin_id.clone(),
        },
        Some(ItemType::Synthetic),
        vec![ContentBlock::special(plugin_block(payload))],
        false,
        format!("dedup-{id}"),
        None,
        Timestamp::from_unix_millis(created_at),
    )
}

#[test]
fn inv_plg_8_inv_mod_1_inv_mod_6_render_plugin_block_marker_once_body_only() {
    // INV-PLG-8 / INV-MOD-1 / INV-MOD-6: Plugin rendering is deterministic,
    // wraps only the sanitized body with the derived marker exactly once,
    // never renders data, and rejects empty/injected payloads.
    let data = JsonValue::Object(
        [(
            "secret".to_owned(),
            JsonValue::String("hidden data".to_owned()),
        )]
        .into_iter()
        .collect(),
    );
    let payload = plugin_payload("visible body text", Some(data));
    let rendered = render_plugin_block(&payload).expect("render");
    assert_eq!(
        rendered,
        "<agos_plugin_probe.probe.notice.v1>\nvisible body text\n</agos_plugin_probe.probe.notice.v1>"
    );
    assert_eq!(
        rendered
            .matches("<agos_plugin_probe.probe.notice.v1>")
            .count(),
        1
    );
    assert_eq!(
        rendered
            .matches("</agos_plugin_probe.probe.notice.v1>")
            .count(),
        1
    );
    assert!(!rendered.contains("hidden data"));
    assert!(!rendered.contains("secret"));
    assert_eq!(rendered, render_plugin_block(&payload).unwrap());

    let block = plugin_block(payload.clone());
    assert_eq!(render_special(&block).unwrap(), rendered);
    assert!(render_special_block(SpecialKind::Plugin, &SpecialPayload::Plugin(payload)).is_err());

    // Unknown unregistered plugin/kind still renders generically by body.
    let ghost = PluginBlockPayload::new("ghost", "ghost.future.kind", "ghost body", None).unwrap();
    let rendered = render_plugin_block(&ghost).unwrap();
    assert_eq!(
        rendered,
        "<agos_plugin_ghost.ghost.future.kind.v1>\nghost body\n</agos_plugin_ghost.ghost.future.kind.v1>"
    );

    // Empty/whitespace/injected bodies fail closed.
    for body in ["", "   ", "<agos_plugin_probe.probe.notice.v1>\nx"] {
        let raw = PluginBlockPayload {
            plugin_id: "probe".to_owned(),
            plugin_kind: "probe.notice".to_owned(),
            body: body.to_owned(),
            data: None,
        };
        assert!(render_plugin_block(&raw).is_err(), "accepted body {body:?}");
    }
}

#[test]
fn inv_plg_8_inv_mod_1_inv_mod_3_normalized_json_and_fingerprint_cover_plugin_payload_and_data() {
    // INV-PLG-8 / INV-MOD-1 / INV-MOD-3: normalized JSON/fingerprint include
    // stable Plugin payload/data and exclude envelope IDs/timestamps.
    let data_a = JsonValue::Object(
        [
            ("b".to_owned(), JsonValue::Integer(2)),
            ("a".to_owned(), JsonValue::Integer(1)),
        ]
        .into_iter()
        .collect(),
    );
    let payload = plugin_payload("plugin body", Some(data_a));
    let message_a = plugin_message("0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a01", payload.clone(), 10);
    let input_a = ModelInput::new(vec![message_a.clone()]);
    let normalized = input_a.normalized_json();
    let content = &normalized["messages"][0]["content"][0];
    assert_eq!(normalized["messages"][0]["role"], json!("user"));
    assert_eq!(
        normalized["messages"][0]["source"],
        json!({"kind": "plugin", "plugin_id": "probe"})
    );
    assert_eq!(content["type"], json!("special"));
    assert_eq!(content["kind"], json!("Plugin"));
    assert_eq!(
        content["marker"],
        json!("<agos_plugin_probe.probe.notice.v1>")
    );
    assert_eq!(
        content["provenance"],
        json!({"kind": "plugin", "plugin_id": "probe"})
    );
    assert_eq!(content["payload"]["plugin_id"], json!("probe"));
    assert_eq!(content["payload"]["plugin_kind"], json!("probe.notice"));
    assert_eq!(content["payload"]["body"], json!("plugin body"));
    let data_text = serde_json::to_string(&content["payload"]["data"]).unwrap();
    assert_eq!(data_text, r#"{"a":1,"b":2}"#);
    let serialized = serde_json::to_string(&normalized).unwrap();
    for forbidden in [
        "\"id\"",
        "\"thread_id\"",
        "\"created_at\"",
        "\"wake\"",
        "\"dedup_key\"",
    ] {
        assert!(!serialized.contains(forbidden), "leaked {forbidden}");
    }

    // Different IDs/timestamps -> identical normalized JSON and fingerprint.
    let message_b = plugin_message("0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a02", payload.clone(), 999);
    let input_b = ModelInput::new(vec![message_b]);
    assert_eq!(input_a.normalized_json(), input_b.normalized_json());
    assert_eq!(input_a.fingerprint(), input_b.fingerprint());

    // Body/kind/data/plugin_id/order changes alter fingerprint.
    for changed in [
        plugin_payload("different body", None),
        PluginBlockPayload::new("probe", "probe.other", "plugin body", None).unwrap(),
        PluginBlockPayload::new("other", "probe.notice", "plugin body", None).unwrap(),
        plugin_payload(
            "plugin body",
            Some(JsonValue::Object(
                [("a".to_owned(), JsonValue::Integer(1))]
                    .into_iter()
                    .collect(),
            )),
        ),
    ] {
        let input = ModelInput::new(vec![plugin_message(
            "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a03",
            changed,
            1,
        )]);
        assert_ne!(input_a.fingerprint(), input.fingerprint());
    }
    let user = Message::new(
        MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a04").unwrap(),
        ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").unwrap(),
        MessageSource::User,
        vec![ContentBlock::text("hi", Provenance::User)],
        true,
        "user",
        Timestamp::from_unix_millis(1),
    );
    let unordered = ModelInput::new(vec![
        plugin_message("0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a05", payload, 1),
        user,
    ]);
    assert_ne!(input_a.fingerprint(), unordered.fingerprint());
}

#[test]
fn inv_plg_8_inv_mod_6_unknown_plugin_block_projects_as_user_content() {
    // INV-PLG-8 / INV-MOD-6: old/unknown plugin blocks still project as user
    // content with structured payload and render generically by body.
    let unknown = PluginBlockPayload::new(
        "retired",
        "retired.custom.kind",
        "kept body",
        Some(JsonValue::Object(Default::default())),
    )
    .unwrap();
    let message = plugin_message("0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a06", unknown.clone(), 5);
    let input = ModelInput::new(vec![message]);
    let normalized = input.normalized_json();
    assert_eq!(normalized["messages"][0]["role"], json!("user"));
    assert_eq!(
        normalized["messages"][0]["content"][0]["payload"]["plugin_kind"],
        json!("retired.custom.kind")
    );
    let rendered = render_plugin_block(&unknown).unwrap();
    assert!(rendered.contains("kept body"));
    assert!(rendered.starts_with("<agos_plugin_retired.retired.custom.kind.v1>"));
}
