//! Offline rig projection, cache-prefix, and invalid-special tests.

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

fn user_message(_g: &(), text: &str) -> Message {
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

fn special_message(
    _g: &(),
    payload: SpecialPayload,
    provenance: Provenance,
    source: MessageSource,
    dedup: &str,
    created_at: u64,
) -> Message {
    let block = SpecialBlock::new(payload, provenance).expect("special block");
    Message::from_parts(
        next_message_id(),
        thread_id(),
        source,
        Some(ItemType::Synthetic),
        vec![ContentBlock::Special(block)],
        false,
        dedup,
        None,
        Timestamp::from_unix_millis(created_at),
    )
}

fn memory_context(g: &(), body: &str, dedup: &str) -> Message {
    special_message(
        g,
        SpecialPayload::MemoryContext(MemoryContextPayload {
            body: body.to_owned(),
        }),
        Provenance::Memory,
        MessageSource::Memory,
        dedup,
        2,
    )
}

fn base_system() -> SystemSection {
    SystemSection::new(Provenance::Memory, MEMORY_CONTEXT_MARKER, "memory usage")
}

#[test]
fn inv_mod_5_inv_mod_6_special_projects_as_user_content_and_preserves_prefix() {
    // INV-MOD-5 / INV-MOD-6: special blocks are canonical user-role content,
    // never request-level temporary injections; appending preserves the full old prefix.
    let g = ();
    let shared = vec![
        user_message(&g, "hello"),
        memory_context(&g, "<memory_rules>r</memory_rules>", "memory-1"),
    ];
    let old_input = ModelInput::new(shared.clone()).with_system_section(base_system());
    let old_prefix = provider_cache_prefix(RigProvider::OpenAiCompatible, "model", &old_input)
        .expect("old prefix");
    assert_eq!(old_prefix.messages.len(), 2);
    let special_bytes = String::from_utf8_lossy(&old_prefix.messages[1]);
    assert_eq!(special_bytes.matches(MEMORY_CONTEXT_MARKER).count(), 1);
    assert!(special_bytes.contains("<memory_rules>r</memory_rules>"));
    // The special block message is projected as user-role content in rig messages.
    let special_json: Value = serde_json::from_slice(&old_prefix.messages[1]).expect("json");
    assert!(special_json.to_string().contains("user"));

    let new_message = user_message(&g, "next");
    let new_special = memory_context(&g, "<memory_rules>r2</memory_rules>", "memory-2");
    let mut appended = shared.clone();
    appended.push(new_message);
    appended.push(new_special);
    let new_input = ModelInput::new(appended).with_system_section(base_system());
    let new_prefix = provider_cache_prefix(RigProvider::OpenAiCompatible, "model", &new_input)
        .expect("new prefix");
    assert_eq!(new_prefix.messages.len(), 4);
    assert_eq!(&new_prefix.messages[..2], &old_prefix.messages[..2]);
    assert_eq!(old_prefix.system, new_prefix.system);
    assert_eq!(old_prefix.tools, new_prefix.tools);
    let matched = match_cache_prefix(&old_prefix, &new_prefix);
    assert_eq!(matched.matched_prefix_bytes, old_prefix.total_bytes());
    assert_eq!(matched.first_diff_layer, CacheDiffLayer::Messages);
    assert_eq!(matched.first_diff_segment, Some(2));
    assert!(matched.cache_hit_ratio < 1.0);
}

#[test]
fn inv_mod_5_inv_mod_6_fork_shared_prefix_with_special_is_byte_identical() {
    // INV-MOD-5: forks inherit the exact shared prefix including special blocks;
    // fork-own blocks append only after the shared prefix.
    let g = ();
    let shared = vec![
        user_message(&g, "hello"),
        memory_context(&g, "<memory_rules>r</memory_rules>", "memory-1"),
    ];
    let source_input = ModelInput::new(shared.clone()).with_system_section(base_system());
    let source_prefix =
        provider_cache_prefix(RigProvider::OpenAiCompatible, "model", &source_input)
            .expect("source prefix");
    let mut fork_messages = shared;
    fork_messages.push(special_message(
        &g,
        SpecialPayload::ErrorContext(ErrorContextPayload {
            agos_code: Some("code".to_owned()),
            message: "boom".to_owned(),
            retryable: false,
        }),
        Provenance::System,
        MessageSource::System,
        "error-context",
        3,
    ));
    let fork_input = ModelInput::new(fork_messages).with_system_section(base_system());
    let fork_prefix = provider_cache_prefix(RigProvider::OpenAiCompatible, "model", &fork_input)
        .expect("fork prefix");
    assert_eq!(fork_prefix.system, source_prefix.system);
    assert_eq!(fork_prefix.tools, source_prefix.tools);
    assert_eq!(&fork_prefix.messages[..2], &source_prefix.messages[..2]);
    assert_eq!(fork_prefix.messages.len(), 3);
    let matched = match_cache_prefix(&source_prefix, &fork_prefix);
    assert_eq!(matched.matched_prefix_bytes, source_prefix.total_bytes());
    assert_eq!(matched.first_diff_layer, CacheDiffLayer::Messages);
    assert_eq!(matched.first_diff_segment, Some(2));
}

#[test]
fn inv_mod_6_invalid_special_input_is_non_retryable_invalid_input() {
    // INV-MOD-6: invalid special shapes fail closed as driver invalid_input.
    let g = ();
    let mut broken = memory_context(&g, "<memory_rules>r</memory_rules>", "memory-1");
    broken.source = MessageSource::Model;
    let input = ModelInput::new(vec![broken]);
    let error = provider_cache_prefix(RigProvider::OpenAiCompatible, "model", &input)
        .expect_err("assistant special must fail");
    assert_eq!(error.kind(), ModelErrorKind::Driver);
    assert_eq!(error.agos_code(), Some("invalid_input"));
    assert!(!error.retryable());

    // Mixed special + text message rejected.
    let mixed = Message::from_parts(
        next_message_id(),
        thread_id(),
        MessageSource::System,
        Some(ItemType::Synthetic),
        vec![
            ContentBlock::text("x", Provenance::System),
            ContentBlock::Special(
                SpecialBlock::new(
                    SpecialPayload::MemoryContext(MemoryContextPayload {
                        body: "<memory_rules>r</memory_rules>".to_owned(),
                    }),
                    Provenance::Memory,
                )
                .expect("block"),
            ),
        ],
        false,
        "mixed",
        None,
        Timestamp::from_unix_millis(1),
    );
    let error = provider_cache_prefix(
        RigProvider::OpenAiCompatible,
        "model",
        &ModelInput::new(vec![mixed]),
    )
    .expect_err("mixed special must fail");
    assert_eq!(error.agos_code(), Some("invalid_input"));
}
