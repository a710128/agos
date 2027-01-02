//! Domain tests for the generic Plugin special block envelope (INV-PLG-8 / INV-MOD-6).

use agos_domain::*;
use serde_json::json;
use std::collections::BTreeSet;

fn plugin_payload(body: &str, data: Option<JsonValue>) -> PluginBlockPayload {
    PluginBlockPayload::new("probe", "probe.notice", body, data).expect("valid plugin payload")
}

fn plugin_block() -> SpecialBlock {
    let data = JsonValue::Object(
        [
            ("b".to_owned(), JsonValue::Integer(2)),
            (
                "a".to_owned(),
                JsonValue::Array(vec![JsonValue::String("x".to_owned())]),
            ),
        ]
        .into_iter()
        .collect(),
    );
    SpecialBlock::new(
        SpecialPayload::Plugin(plugin_payload("plugin body", Some(data))),
        Provenance::Plugin {
            plugin_id: "probe".to_owned(),
        },
    )
    .expect("valid plugin block")
}

#[test]
fn inv_plg_8_inv_mod_6_plugin_marker_derivation_is_deterministic_readable_and_collision_free() {
    // INV-PLG-8: marker is derived from (plugin_id, plugin_kind, format_version)
    // with the <agos_plugin_...> prefix, readable bounded form, and no collisions.
    assert_eq!(
        derive_plugin_marker("memory", "memory.context", 1).unwrap(),
        "<agos_plugin_memory.memory.context.v1>"
    );
    assert_eq!(
        derive_plugin_marker("probe", "probe.notice", 1).unwrap(),
        derive_plugin_marker("probe", "probe.notice", 1).unwrap()
    );
    let payload_for_marker = SpecialPayload::Plugin(
        PluginBlockPayload::new("probe", "probe.notice", "b", None).unwrap(),
    );
    assert_eq!(
        payload_for_marker.marker(),
        "<agos_plugin_probe.probe.notice.v1>"
    );
    assert_eq!(
        payload_for_marker.marker_for_version(2),
        "<agos_plugin_probe.probe.notice.v2>"
    );
    let tuples = [
        ("a_b", "c", 1),
        ("a", "b_c", 1),
        ("a.b", "c", 1),
        ("a", "b.c", 1),
        ("probe", "x.v1", 1),
        ("probe", "x", 1),
        ("probe", "x", 2),
        ("probe", "x.v1.v2", 1),
        ("probe", "x_1", 1),
        ("probe-x", "x1", 1),
    ];
    let mut markers = BTreeSet::new();
    for (plugin_id, kind, version) in tuples {
        if let Ok(marker) = derive_plugin_marker(plugin_id, kind, version) {
            assert!(marker.starts_with("<agos_plugin_"));
            assert!(
                markers.insert(marker),
                "marker collision for {plugin_id}/{kind}/{version}"
            );
        }
    }
    // Invalid plugin id/token combinations are rejected.
    assert!(derive_plugin_marker("a.b", "x", 1).is_err());
    assert!(derive_plugin_marker("probe", "Upper", 1).is_err());
    assert!(derive_plugin_marker("a", "x", 1).is_err());
    assert!(derive_plugin_marker("a".repeat(33).as_str(), "x", 1).is_err());
    assert!(derive_plugin_marker("probe", "a".repeat(65).as_str(), 1).is_err());
    let max_marker =
        derive_plugin_marker("a".repeat(32).as_str(), "a".repeat(64).as_str(), u16::MAX).unwrap();
    assert!(max_marker.len() <= 128);
    for core_marker in ALL_SPECIAL_MARKERS {
        assert_ne!(
            derive_plugin_marker("probe", "probe.notice", 1).unwrap(),
            core_marker
        );
    }
}

#[test]
fn inv_plg_8_plugin_block_roundtrip_strict_wire_and_canonical_data() {
    // INV-PLG-8 / INV-MOD-6: Plugin block roundtrips through strict JSON with
    // canonical data keys and plugin source/provenance.
    let block = plugin_block();
    assert_eq!(block.kind, SpecialKind::Plugin);
    assert_eq!(block.marker, "<agos_plugin_probe.probe.notice.v1>");
    assert_eq!(block.payload.marker(), block.marker);
    let value = serde_json::to_value(&block).expect("serialize block");
    assert_eq!(value["kind"], json!("Plugin"));
    assert_eq!(
        value["marker"],
        json!("<agos_plugin_probe.probe.notice.v1>")
    );
    assert_eq!(
        value["provenance"],
        json!({"kind": "plugin", "plugin_id": "probe"})
    );
    let data_text = serde_json::to_string(&value["payload"]["data"]).unwrap();
    assert_eq!(data_text, r#"{"a":["x"],"b":2}"#);
    let decoded: SpecialBlock = serde_json::from_value(value.clone()).expect("deserialize");
    assert_eq!(decoded, block);

    let message = Message::from_parts(
        MessageId::parse("msg_018f0000-0000-7000-8000-000000000001").unwrap(),
        ThreadId::parse("thr_018f0000-0000-7000-8000-000000000001").unwrap(),
        MessageSource::Plugin {
            plugin_id: "probe".to_owned(),
        },
        Some(ItemType::Synthetic),
        vec![ContentBlock::special(block.clone())],
        false,
        "plugin",
        None,
        Timestamp::from_unix_millis(1),
    );
    validate_special_message(&message).expect("valid Plugin message");
    let message_value = serde_json::to_value(&message).expect("serialize message");
    assert_eq!(
        message_value["source"],
        json!({"kind": "plugin", "plugin_id": "probe"})
    );
    assert_eq!(
        message_value["content"][0]["provenance"],
        json!({"kind": "plugin", "plugin_id": "probe"})
    );
    let decoded_message: Message = serde_json::from_value(message_value).expect("decode message");
    assert_eq!(decoded_message.content, message.content);
    assert_eq!(decoded_message.source, message.source);

    // Unknown unregistered plugin_id/kind still validates generically.
    let ghost = SpecialBlock::new(
        SpecialPayload::Plugin(
            PluginBlockPayload::new("ghost", "ghost.future.kind", "ghost body", None).unwrap(),
        ),
        Provenance::Plugin {
            plugin_id: "ghost".to_owned(),
        },
    )
    .unwrap();
    assert_eq!(ghost.marker, "<agos_plugin_ghost.ghost.future.kind.v1>");
}

#[test]
fn inv_plg_8_plugin_payload_rejects_bad_tokens_body_data_and_limits() {
    // INV-PLG-8: strict validation of plugin_id/kind, body sanitization/size,
    // canonical data (no null/float, bounded), and marker injection.
    for bad_id in [
        "a",
        "core",
        "Upper",
        "bad id",
        "a.b",
        "a".repeat(33).as_str(),
    ] {
        assert!(
            PluginBlockPayload::new(bad_id, "probe.notice", "body", None).is_err(),
            "bad plugin_id accepted: {bad_id:?}"
        );
    }
    for bad_kind in [
        "",
        "Upper",
        "1abc",
        "bad kind",
        "a/b",
        "a".repeat(65).as_str(),
    ] {
        assert!(
            PluginBlockPayload::new("probe", bad_kind, "body", None).is_err(),
            "bad plugin_kind accepted: {bad_kind:?}"
        );
    }
    for body in [
        "",
        "   ",
        "\n\t",
        "a".repeat(PLUGIN_BLOCK_MAX_BODY_BYTES + 1).as_str(),
    ] {
        assert!(
            PluginBlockPayload::new("probe", "probe.notice", body, None).is_err(),
            "bad body accepted len={}",
            body.len()
        );
    }
    for body in [
        "<agos_plugin_probe.probe.notice.v1>",
        "</agos_plugin_probe.probe.notice.v1>",
        "text <agos_plugin_other.kind.v1> more",
        "core <agos_memory_context> tag",
        "core </agos_error_context> tag",
    ] {
        assert!(
            PluginBlockPayload::new("probe", "probe.notice", body, None).is_err(),
            "raw plugin marker accepted: {body}"
        );
    }
    let max_data_body = "x".repeat(PLUGIN_BLOCK_MAX_BODY_BYTES);
    assert!(PluginBlockPayload::new("probe", "probe.notice", max_data_body, None).is_ok());

    // Data rejects null/float anywhere and enforces the canonical size bound.
    for data in [
        JsonValue::Null,
        JsonValue::Float(1.0),
        JsonValue::Array(vec![JsonValue::Null]),
        JsonValue::Array(vec![JsonValue::Float(0.5)]),
        JsonValue::Object([("k".to_owned(), JsonValue::Null)].into_iter().collect()),
        JsonValue::Object(
            [("k".to_owned(), JsonValue::Float(2.5))]
                .into_iter()
                .collect(),
        ),
    ] {
        assert!(
            PluginBlockPayload::new("probe", "probe.notice", "body", Some(data.clone())).is_err(),
            "bad data accepted: {data:?}"
        );
    }
    let max_string = "x".repeat(PLUGIN_BLOCK_MAX_DATA_BYTES - 2);
    assert_eq!(max_string.len() + 2, PLUGIN_BLOCK_MAX_DATA_BYTES);
    assert!(
        PluginBlockPayload::new(
            "probe",
            "probe.notice",
            "body",
            Some(JsonValue::String(max_string))
        )
        .is_ok()
    );
    let too_large = "x".repeat(PLUGIN_BLOCK_MAX_DATA_BYTES - 1);
    assert!(
        PluginBlockPayload::new(
            "probe",
            "probe.notice",
            "body",
            Some(JsonValue::String(too_large))
        )
        .is_err()
    );
    assert!(
        PluginBlockPayload::new(
            "probe",
            "probe.notice",
            "body",
            Some(JsonValue::Object(Default::default()))
        )
        .is_ok()
    );
}

#[test]
fn inv_plg_8_plugin_wire_rejects_unknown_kind_version_fields_markers_and_source_mismatch() {
    // INV-PLG-8 / INV-MOD-6: unknown kind/version/field/marker and source/provenance
    // mismatches fail closed.
    let block = plugin_block();
    let value = serde_json::to_value(&block).unwrap();
    let mut unknown_kind = value.clone();
    unknown_kind["kind"] = json!("FuturePlugin");
    assert!(serde_json::from_value::<SpecialBlock>(unknown_kind).is_err());
    let mut unknown_version = value.clone();
    unknown_version["format_version"] = json!(2);
    assert!(serde_json::from_value::<SpecialBlock>(unknown_version).is_err());
    for (field, replacement) in [
        ("kind", json!("Plugin")),
        ("marker", json!("<agos_plugin_probe.other.v1>")),
        (
            "provenance",
            json!({"kind": "plugin", "plugin_id": "other"}),
        ),
    ] {
        let mut bad = value.clone();
        if field == "kind" {
            bad["payload"]["plugin_id"] = json!("other");
        } else {
            bad[field] = replacement;
        }
        assert!(
            serde_json::from_value::<SpecialBlock>(bad).is_err(),
            "bad field {field} accepted"
        );
    }
    for mutation in [
        json!({"plugin_id": "probe", "plugin_kind": "probe.notice"}),
        json!({"plugin_id": "probe", "plugin_kind": "probe.notice", "body": "b", "extra": 1}),
        json!({"plugin_id": "probe", "plugin_kind": "probe.notice", "body": "b", "data": null}),
        json!({"plugin_id": "PROBE", "plugin_kind": "probe.notice", "body": "b"}),
        json!({"plugin_id": "probe", "plugin_kind": "Bad Kind", "body": "b"}),
        json!({"plugin_id": "probe", "plugin_kind": "probe.notice", "body": ""}),
        json!({"plugin_id": "probe", "plugin_kind": "probe.notice", "body": "b", "data": {"x": null}}),
        json!({"plugin_id": "probe", "plugin_kind": "probe.notice", "body": "b", "data": [1.5]}),
    ] {
        let mut bad = value.clone();
        bad["payload"] = mutation;
        assert!(
            serde_json::from_value::<SpecialBlock>(bad).is_err(),
            "bad payload accepted"
        );
    }

    // Block provenance must be Plugin with matching id.
    assert!(
        SpecialBlock::new(
            SpecialPayload::Plugin(plugin_payload("body", None)),
            Provenance::System
        )
        .is_err()
    );
    assert!(
        SpecialBlock::new(
            SpecialPayload::Plugin(plugin_payload("body", None)),
            Provenance::Plugin {
                plugin_id: "other".to_owned()
            }
        )
        .is_err()
    );
    assert!(
        SpecialBlock::new(
            SpecialPayload::Plugin(plugin_payload("body", None)),
            Provenance::User
        )
        .is_err()
    );

    // Message/source constraints: mismatched source or core kind with Plugin source.
    let valid = Message::from_parts(
        MessageId::parse("msg_018f0000-0000-7000-8000-000000000002").unwrap(),
        ThreadId::parse("thr_018f0000-0000-7000-8000-000000000002").unwrap(),
        MessageSource::Plugin {
            plugin_id: "probe".to_owned(),
        },
        Some(ItemType::Synthetic),
        vec![ContentBlock::special(block.clone())],
        false,
        "plugin-source",
        None,
        Timestamp::from_unix_millis(1),
    );
    validate_special_message(&valid).expect("valid source");
    for source in [
        MessageSource::System,
        MessageSource::Plugin {
            plugin_id: "other".to_owned(),
        },
    ] {
        let mut bad = valid.clone();
        bad.source = source;
        assert!(validate_special_message(&bad).is_err());
    }
    let mut wrong_item = valid.clone();
    wrong_item.item_type = Some(ItemType::User);
    assert!(validate_special_message(&wrong_item).is_err());
    let mut assistant = valid.clone();
    assistant.source = MessageSource::Model;
    assert!(validate_special_message(&assistant).is_err());
    let mut mixed = valid.clone();
    mixed
        .content
        .push(ContentBlock::text("mixed", Provenance::User));
    assert!(validate_special_message(&mixed).is_err());
    let mut two = valid.clone();
    two.content.push(ContentBlock::Special(block));
    assert!(validate_special_message(&two).is_err());
}

#[test]
fn inv_plg_8_inv_mod_6_sanitize_covers_plugin_markers_and_rejects_outer_injection() {
    // INV-PLG-8 / INV-MOD-6: sanitize neutralizes core and any <agos_plugin_...>
    // tags; raw outer marker injection is rejected and sanitized payload validates.
    let text = "a <agos_plugin_probe.x.v1> b </agos_plugin_probe.x.v1> c <agos_memory_context> d";
    let sanitized = sanitize_special_text(text);
    assert!(!sanitized.contains("<agos_plugin_"));
    assert!(!sanitized.contains("</agos_plugin_"));
    assert!(!sanitized.contains("<agos_memory_context>"));
    assert!(sanitized.contains("&lt;agos_plugin_probe.x.v1&gt;"));
    assert!(sanitized.contains("&lt;/agos_plugin_probe.x.v1&gt;"));
    assert_eq!(sanitize_special_text(&sanitized), sanitized);

    // Nested/malformed plugin tag spans are fully escaped, never partially
    // neutralized into a residual inner marker.
    let nested = sanitize_special_text("pre <agos_plugin_a <agos_plugin_b> post");
    assert!(!nested.contains("<agos_plugin_"), "nested leak: {nested}");
    assert!(!nested.contains('<'), "nested angle leak: {nested}");
    assert!(nested.contains("&lt;agos_plugin_a &lt;agos_plugin_b&gt;"));
    let unclosed = sanitize_special_text("pre <agos_plugin_a <agos_plugin_b");
    assert!(
        !unclosed.contains("<agos_plugin_"),
        "unclosed leak: {unclosed}"
    );

    let raw = PluginBlockPayload {
        plugin_id: "probe".to_owned(),
        plugin_kind: "probe.notice".to_owned(),
        body: "<agos_plugin_probe.probe.notice.v1> body".to_owned(),
        data: None,
    };
    assert!(raw.validate().is_err());
    assert!(
        SpecialBlock::new(
            SpecialPayload::Plugin(raw),
            Provenance::Plugin {
                plugin_id: "probe".to_owned()
            }
        )
        .is_err()
    );
    let payload = SpecialPayload::Plugin(PluginBlockPayload {
        plugin_id: "probe".to_owned(),
        plugin_kind: "probe.notice".to_owned(),
        body: "<agos_plugin_probe.probe.notice.v1> body </agos_plugin_probe.other.v1>".to_owned(),
        data: None,
    });
    let sanitized_payload = payload.sanitize_markers();
    let block = SpecialBlock::new(
        sanitized_payload.clone(),
        Provenance::Plugin {
            plugin_id: "probe".to_owned(),
        },
    )
    .expect("sanitized plugin payload valid");
    assert_eq!(block.marker, "<agos_plugin_probe.probe.notice.v1>");
    let body = match &sanitized_payload {
        SpecialPayload::Plugin(payload) => payload.body.as_str(),
        _ => unreachable!(),
    };
    assert!(!body.contains("<agos_plugin_"));
    assert!(body.contains("&lt;agos_plugin_probe.probe.notice.v1&gt;"));
    assert!(body.contains("&lt;/agos_plugin_probe.other.v1&gt;"));
    assert_eq!(
        sanitized_payload.clone().sanitize_markers(),
        sanitized_payload
    );
}
