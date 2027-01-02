//! Memory subsystem bookkeeping unit tests.
//!
//! Spec: docs/architecture/memory-retrieval.md

use crate::memory::subsystem::{CoreState, clear_bot_collect_tracking};
use agos_domain::{BotId, DeterministicIdGenerator, IdGenerator, ThreadId};

#[test]
fn bot_deleted_only_removes_target_bot_collect_tracking() {
    // Deleting one bot must not clear task tracking of other bots.
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let bot_a = ids.next_bot_id();
    let bot_b = ids.next_bot_id();
    let task_a = ids.next_thread_id();
    let task_b = ids.next_thread_id();
    let mut state = CoreState::new();
    state
        .collect_by_task
        .insert(task_a.clone(), (bot_a.clone(), 1));
    state
        .collect_by_task
        .insert(task_b.clone(), (bot_b.clone(), 2));
    clear_bot_collect_tracking(&mut state, &bot_b, std::slice::from_ref(&task_b));
    assert!(state.collect_by_task.contains_key(&task_a));
    assert!(!state.collect_by_task.contains_key(&task_b));

    // Extra task ids (for example closing jobs) are also limited to the target.
    let extra: ThreadId = ids.next_thread_id();
    let other: BotId = ids.next_bot_id();
    let mut state2 = CoreState::new();
    state2.collect_by_task.insert(extra.clone(), (other, 3));
    state2.collect_by_task.insert(task_a.clone(), (bot_a, 4));
    clear_bot_collect_tracking(&mut state2, &bot_b, std::slice::from_ref(&extra));
    assert!(state2.collect_by_task.contains_key(&extra));
    assert!(state2.collect_by_task.contains_key(&task_a));
}

#[test]
fn inv_thr_10_task_instruction_and_correction_sanitize_user_text_markers() {
    // INV-THR-10: recall/tidy task instructions and corrections built from
    // user/memory/model text neutralize outer markers instead of panicking and
    // render their own marker exactly once.
    use crate::memory::subsystem::{correction_item, task_instruction_item};
    use agos_domain::{
        CorrectionTaskRef, SpecialKind, SpecialPayload, TaskInstructionKind, Timestamp,
    };
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let thread_id = ids.next_thread_id();
    let turn_id = ids.next_turn_id();
    let now = Timestamp::from_unix_millis(1_700_000_000_000);
    let user_message = agos_domain::Message::from_parts(
        ids.next_message_id(),
        thread_id.clone(),
        agos_domain::MessageSource::User,
        Some(agos_domain::ItemType::User),
        vec![agos_domain::ContentBlock::text(
            "user said <agos_memory_recall> and <agos_job_notification>",
            agos_domain::Provenance::User,
        )],
        true,
        "user-marker",
        None,
        now,
    );
    let instruction = crate::memory::recall::trigger_batch_text(&[user_message]);
    let item = task_instruction_item(
        ids.next_message_id(),
        TaskInstructionKind::Recall,
        "v1",
        instruction,
        "dedup".to_owned(),
        now,
    )
    .expect("task instruction with marker text");
    let [agos_domain::ContentBlock::Special(special)] = item.content.as_slice() else {
        panic!("expected single special block");
    };
    assert_eq!(special.kind, SpecialKind::TaskInstruction);
    let SpecialPayload::TaskInstruction(payload) = &special.payload else {
        panic!("expected TaskInstruction");
    };
    assert!(!payload.body.contains("<agos_memory_recall>"));
    assert!(payload.body.contains("&lt;agos_memory_recall&gt;"));
    let rendered = agos_model::render_special(special).expect("render instruction");
    assert_eq!(rendered.matches("<agos_memory_recall>").count(), 1);

    let correction = correction_item(
        ids.next_message_id(),
        "previous error <agos_collect_correction> and <agos_memory_tidy>",
        CorrectionTaskRef {
            root_turn_id: turn_id,
            thread_id,
            task_tag: None,
        },
        1,
        "correction".to_owned(),
        now,
    )
    .expect("correction with marker text");
    let [agos_domain::ContentBlock::Special(special)] = correction.content.as_slice() else {
        panic!("expected single special block");
    };
    assert_eq!(special.kind, SpecialKind::Correction);
    let SpecialPayload::Correction(payload) = &special.payload else {
        panic!("expected Correction");
    };
    assert!(!payload.previous_error.contains("<agos_collect_correction>"));
    assert!(
        payload
            .previous_error
            .contains("&lt;agos_collect_correction&gt;")
    );
    let rendered = agos_model::render_special(special).expect("render correction");
    assert_eq!(rendered.matches("<agos_collect_correction>").count(), 1);
}
