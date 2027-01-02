#![allow(missing_docs)]
mod s5b1_common;

use agos_bot::memory::config::MemoryConfig;
use agos_domain::*;
use agos_kernel::*;
use agos_model::*;
use agos_runtime_host::{HostClock, ManualClock};
use agos_storage::Storage;
use agos_thread::*;
use s5b1_common::*;
use std::sync::Arc;
use std::time::Duration;

fn predicted_bot(ids: &Arc<DeterministicIdGenerator>) -> BotId {
    let clone = (**ids).clone();
    clone.next_bot_id()
}

fn simple_kernel_no_memory(
    home: &TempHome,
    main: Arc<RoutingDriver>,
    clock: &Arc<ManualClock>,
    ids: &Arc<DeterministicIdGenerator>,
) -> Kernel {
    let storage = Storage::open(home.db_path()).expect("storage");
    let clock_trait: Arc<dyn HostClock> = Arc::clone(clock) as Arc<dyn HostClock>;
    let ids_trait: Arc<dyn IdGenerator> = Arc::clone(ids) as Arc<dyn IdGenerator>;
    let ports = KernelPorts::new(
        storage,
        Arc::clone(&main) as Arc<dyn ModelDriver>,
        clock_trait,
        ids_trait,
        default_runtime(),
    );
    Kernel::assemble(ports, KernelHooks::default()).expect("assemble plain")
}

#[test]
fn inv_mem_11_startup_journal_reconciliation_dispatches_missing_root_turn_once() {
    // INV-MEM-11: startup reconciliation derives durable terminal root turns
    // and dispatches the collector for a missing journal line exactly once.
    let home = TempHome::new();
    let clock = Arc::new(ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let main = RoutingDriver::new("main");
    main.push_main(TestReply::Text("saved answer".to_owned()));
    let kernel = simple_kernel_no_memory(&home, Arc::clone(&main), &clock, &ids);
    let bot_id = kernel
        .create_bot(Some("reconcile".to_owned()), None)
        .unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("src".to_owned()), None)
        .unwrap();
    let item = make_item(&*ids, &clock, "durable question");
    let trigger_id = item.id.clone();
    kernel.send(&thread, item).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "saved answer"));
    kernel.flush_storage().unwrap();
    kernel.shutdown().unwrap();
    drop(kernel);
    persist_bot_plugin(
        &home.db_path(),
        &bot_id,
        agos_bot::default_memory_registration(),
    );

    // Second process: memory startup reconciles the durable settled root turn.
    let bg = RoutingDriver::new("bg");
    bg.push_collect(TestReply::Text(add_fact_json(
        &trigger_id,
        "reconciled durable answer",
        "body",
    )));
    let clock2 = Arc::new(ManualClock::new(START_MS + 1_000));
    let ids2 = Arc::new(DeterministicIdGenerator::new(START_MS + 1_000));
    let main2 = RoutingDriver::new("main2");
    let (kernel2, _memory2) = assemble_memory(
        &home,
        Arc::clone(&main2),
        Arc::clone(&bg),
        &clock2,
        &ids2,
        default_runtime(),
        MemoryConfig::default(),
        None,
        None,
    );
    assert!(wait_until(Duration::from_secs(5), || !journal_lines(
        &home, &bot_id
    )
    .is_empty()));
    assert!(wait_until(Duration::from_secs(5), || {
        kernel2.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    assert_eq!(bg.call_count("collect"), 1);
    let lines = journal_lines(&home, &bot_id);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].thread_id, thread);
    assert_eq!(lines[0].trigger_message_id, trigger_id);
    assert_eq!(lines[0].summary, "reconciled durable answer");
    assert_eq!(lines[0].prompt_version, "collect@4");
    kernel2.shutdown().unwrap();
    let store = open_inspect(&home, &bot_id).expect("store");
    assert!(store.state().pending.is_empty());
    drop(store);

    // Third process: existing journal suppresses reconciliation (no duplicates).
    let bg3 = RoutingDriver::new("bg3");
    let clock3 = Arc::new(ManualClock::new(START_MS + 2_000));
    let ids3 = Arc::new(DeterministicIdGenerator::new(START_MS + 2_000));
    let main3 = RoutingDriver::new("main3");
    let (kernel3, _memory3) = assemble_memory(
        &home,
        Arc::clone(&main3),
        Arc::clone(&bg3),
        &clock3,
        &ids3,
        default_runtime(),
        MemoryConfig::default(),
        None,
        None,
    );
    assert_eq!(wait_idle(&kernel3), IdleStatus::Idle);
    assert_eq!(bg3.call_count("collect"), 0);
    assert_eq!(journal_lines(&home, &bot_id).len(), 1);
    kernel3.shutdown().unwrap();
}

#[test]
fn inv_mem_12_pending_persisted_before_crash_recovers_and_commits_without_duplicates() {
    // INV-MEM-12 / INV-MEM-11: a pending manifest persisted before the model
    // survives shutdown/crash and is re-dispatched on startup exactly once.
    let home = TempHome::new();
    let clock = Arc::new(ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let main = RoutingDriver::new("main");
    main.push_main(TestReply::Text("answer before crash".to_owned()));
    let bg = RoutingDriver::new("bg");
    let gate = BlockGate::new();
    let item = make_item(&*ids, &clock, "crash question");
    let trigger_id = item.id.clone();
    bg.push_collect(TestReply::Block {
        gate: Arc::clone(&gate),
        text: add_fact_json(&trigger_id, "unused before crash", "body"),
    });
    let (kernel, memory) = assemble_memory(
        &home,
        Arc::clone(&main),
        Arc::clone(&bg),
        &clock,
        &ids,
        default_runtime(),
        MemoryConfig::default(),
        None,
        None,
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel.send(&thread, item).unwrap();
    assert!(gate.wait_entered(Duration::from_secs(5)));
    kernel.flush_storage().unwrap();
    let state_text =
        std::fs::read_to_string(memory_root(&home, &bot_id).join("state.json")).unwrap();
    assert!(state_text.contains(trigger_id.as_str()));
    assert!(journal_lines(&home, &bot_id).is_empty());
    // Tombstone the source while the pending manifest remains persisted; the
    // detached collector task must still complete after restart via read-only history.
    kernel
        .delete_thread(&thread, Some("source tombstone".to_owned()))
        .unwrap();
    assert_eq!(
        kernel.get_thread(&thread).unwrap().lifecycle,
        LifecycleState::Deleted
    );
    kernel.shutdown().unwrap();
    drop(kernel);
    drop(memory);
    let pending_before = open_inspect(&home, &bot_id).expect("store after shutdown");
    assert_eq!(pending_before.state().pending.len(), 1);
    assert!(pending_before.state().pending[0].attempts >= 1);
    drop(pending_before);

    let bg2 = RoutingDriver::new("bg2");
    bg2.push_collect(TestReply::Text(add_fact_json(
        &trigger_id,
        "recovered pending turn",
        "body",
    )));
    let clock2 = Arc::new(ManualClock::new(START_MS + 1_000));
    let ids2 = Arc::new(DeterministicIdGenerator::new(START_MS + 1_000));
    let main2 = RoutingDriver::new("main2");
    let (kernel2, _memory2) = assemble_memory(
        &home,
        Arc::clone(&main2),
        Arc::clone(&bg2),
        &clock2,
        &ids2,
        default_runtime(),
        MemoryConfig::default(),
        None,
        None,
    );
    assert!(wait_until(Duration::from_secs(5), || !journal_lines(
        &home, &bot_id
    )
    .is_empty()));
    assert!(wait_until(Duration::from_secs(5), || {
        kernel2.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    let lines = journal_lines(&home, &bot_id);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].summary, "recovered pending turn");
    assert_eq!(lines[0].trigger_message_id, trigger_id);
    assert_eq!(bg2.call_count("collect"), 1);
    kernel2.shutdown().unwrap();
    let store = open_inspect(&home, &bot_id).expect("store");
    assert!(store.state().pending.is_empty());
    let entries: usize = store
        .view()
        .healthy_pages()
        .map(|page| page.entries.len())
        .sum();
    assert_eq!(entries, 1);
    drop(store);

    // Restart again: completed journal suppresses any redispatch or duplicate entry.
    let bg3 = RoutingDriver::new("bg3");
    let clock3 = Arc::new(ManualClock::new(START_MS + 2_000));
    let ids3 = Arc::new(DeterministicIdGenerator::new(START_MS + 2_000));
    let main3 = RoutingDriver::new("main3");
    let (kernel3, _memory3) = assemble_memory(
        &home,
        Arc::clone(&main3),
        Arc::clone(&bg3),
        &clock3,
        &ids3,
        default_runtime(),
        MemoryConfig::default(),
        None,
        None,
    );
    assert_eq!(wait_idle(&kernel3), IdleStatus::Idle);
    assert_eq!(bg3.call_count("collect"), 0);
    assert_eq!(journal_lines(&home, &bot_id).len(), 1);
    kernel3.shutdown().unwrap();
    let store = open_inspect(&home, &bot_id).expect("store");
    let entries: usize = store
        .view()
        .healthy_pages()
        .map(|page| page.entries.len())
        .sum();
    assert_eq!(entries, 1);
}

#[test]
fn inv_bot_5_mem_5_bot_deleted_stops_recall_and_rejects_new_work() {
    // INV-MEM-5 / INV-BOT-1 / INV-KER-6: bot deletion stops in-flight recall,
    // rejects new sends/threads, and leaves idle clean.
    let home = TempHome::new();
    let clock = Arc::new(ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let bot_id = predicted_bot(&ids);
    seed_memory_plain(
        &home.dir,
        &bot_id,
        &[("facts.md", "User prefers tea\nDrinks tea.")],
    );
    let gate = BlockGate::new();
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    bg.push_recall(TestReply::Block {
        gate: Arc::clone(&gate),
        text: r#"{"relevant":[],"missing":null}"#.to_owned(),
    });
    let (kernel, _memory) = assemble_memory(
        &home,
        Arc::clone(&main),
        Arc::clone(&bg),
        &clock,
        &ids,
        default_runtime(),
        MemoryConfig::default(),
        None,
        None,
    );
    kernel.create_bot(None, None).unwrap();
    let thread = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel
        .send(&thread, make_item(&*ids, &clock, "gate before delete"))
        .unwrap();
    assert!(gate.wait_entered(Duration::from_secs(5)));
    assert!(wait_until(Duration::from_secs(5), || {
        kernel
            .thread_handle(&thread)
            .unwrap()
            .pending_gate_id()
            .is_some()
    }));
    kernel.delete_bot(&bot_id, Some("bye".to_owned())).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    assert!(matches!(
        kernel.create_thread(&bot_id, None, None),
        Err(KernelError::Conflict(_))
    ));
    assert!(matches!(
        kernel.send(&thread, make_item(&*ids, &clock, "late")),
        Err(KernelError::Conflict(_))
    ));
    assert_eq!(main.call_count("main"), 0);
    assert_eq!(bg.call_count("collect"), 0);
    kernel.shutdown().unwrap();
}

#[test]
fn inv_ker_6_memory_runtime_shutdown_is_idempotent_and_reports_shutting_down() {
    // INV-KER-6 / INV-BOT-3: shutdown clears busy/ephemeral state, is idempotent,
    // and wait_idle reports ShuttingDown after shutdown.
    let home = TempHome::new();
    let clock = Arc::new(ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    let (kernel, memory) = assemble_memory(
        &home,
        Arc::clone(&main),
        Arc::clone(&bg),
        &clock,
        &ids,
        default_runtime(),
        MemoryConfig::default(),
        None,
        None,
    );
    let runtime = memory.runtime();
    assert_eq!(runtime.busy_snapshot(), BusySnapshot::default());
    assert_eq!(runtime.work_counts(), WorkCounts::default());
    assert_eq!(
        kernel.wait_for_extension_idle(Duration::from_millis(20)),
        IdleStatus::Idle
    );
    runtime.shutdown().unwrap();
    runtime.shutdown().unwrap();
    assert_eq!(
        runtime.wait_idle(Duration::from_millis(20)),
        IdleStatus::ShuttingDown
    );
    assert_eq!(runtime.busy_snapshot(), BusySnapshot::default());
    kernel.shutdown().unwrap();
    kernel.shutdown().unwrap();
    assert_eq!(
        kernel.wait_for_extension_idle(Duration::from_millis(20)),
        IdleStatus::ShuttingDown
    );
}
