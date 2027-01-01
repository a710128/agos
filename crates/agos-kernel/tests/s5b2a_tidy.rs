#![allow(missing_docs)]
mod s5b1_common;

use agos_bot::memory::batch::{Batch, BatchActor, EntryDraft, MemoryOp, StatePatch};
use agos_bot::memory::config::MemoryConfig;
use agos_bot::memory::journal::{JournalLine, journal_rel_path};
use agos_bot::memory::model::{EntryId, EntryOrigin, EntryStatus, PagePath};
use agos_bot::memory::render::render_context;
use agos_bot::memory::state::{MEMORY_SCHEMA_VERSION, TidyState};
use agos_bot::memory::store::BotStore;
use agos_domain::*;
use agos_model::*;
use agos_runtime_host::ManualClock;
use agos_thread::*;
use s5b1_common::*;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

const TIDY_MS: u64 = 1_798_862_400_000; // 2027-01-02T04:00:00Z (inside 03:00-08:00 window)
const BEFORE_WINDOW_MS: u64 = 1_798_851_600_000; // 2027-01-02T01:00:00Z
const CATCHUP_MS: u64 = 1_798_977_600_000; // 2027-01-03T12:00:00Z
const NOOP_TIDY: &str = "{\"writes\":[],\"layout\":null}";

fn seed(
    home: &TempHome,
    bot_id: &BotId,
    ids: &Arc<DeterministicIdGenerator>,
    rules: &[&str],
    facts: &[&str],
    journal_dates: &[&str],
    watermark: Option<&str>,
) {
    let _ = ids;
    let seed_ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let ev = seed_ids.next_message_id().to_string();
    let mut store = BotStore::open(&home.dir, bot_id, Arc::new(AcceptAll)).expect("seed open");
    let mut ops = Vec::new();
    for body in rules {
        ops.push(MemoryOp::AddEntry {
            target: PagePath::parse("rules.md").unwrap(),
            draft: EntryDraft::new("2027-01-01", EntryOrigin::Collect, vec![ev.clone()], *body),
        });
    }
    for body in facts {
        ops.push(MemoryOp::AddEntry {
            target: PagePath::parse("facts.md").unwrap(),
            draft: EntryDraft::new("2027-01-01", EntryOrigin::Collect, vec![ev.clone()], *body),
        });
    }
    store
        .commit(
            Batch::new(BatchActor::Collector)
                .with_ops(ops)
                .with_state(StatePatch {
                    pending: None,
                    tidy: Some(TidyState {
                        watermark: watermark.map(str::to_owned),
                        run: None,
                    }),
                }),
        )
        .expect("seed commit");
    drop(store);
    let root = memory_root(home, bot_id);
    for (index, date) in journal_dates.iter().enumerate() {
        let jids = DeterministicIdGenerator::new(1_710_000_000_000 + index as u64 * 10_000);
        let line = JournalLine {
            schema_version: MEMORY_SCHEMA_VERSION,
            date: (*date).to_owned(),
            ts_ms: 1_798_000_000_000,
            thread_id: jids.next_thread_id(),
            root_turn_id: jids.next_turn_id(),
            turn_ids: vec![jids.next_turn_id()],
            outcome: TurnOutcome::Completed,
            trigger_message_id: jids.next_message_id(),
            reply_message_id: Some(jids.next_message_id()),
            message_ids: vec![jids.next_message_id()],
            tool_call_ids: Vec::new(),
            summary: format!("journal summary {date}"),
            evidence: vec![jids.next_message_id().to_string()],
            prompt_version: "collect@2".to_owned(),
        };
        let rel = journal_rel_path(date).unwrap();
        std::fs::write(root.join(rel), line.to_line_string().unwrap()).unwrap();
    }
}

fn read_state(home: &TempHome, bot_id: &BotId) -> String {
    std::fs::read_to_string(memory_root(home, bot_id).join("state.json")).unwrap_or_default()
}

fn open_state(home: &TempHome, bot_id: &BotId) -> agos_bot::memory::state::State {
    let store = open_inspect(home, bot_id).expect("reopen store");
    store.state().clone()
}

fn wait_tidy_calls(bg: &RoutingDriver, count: usize) -> bool {
    wait_until(Duration::from_secs(5), || bg.call_count("tidy") >= count)
}

#[test]
fn inv_mem_17_2_tidy_full_run_units_commit_layout_and_watermark() {
    // INV-MEM-17 / INV-MEM-2 / INV-MEM-6 / INV-MEM-16: tidy walks bounded
    // page and journal-window units as real detached ephemeral read-only tasks,
    // commits incremental layout changes atomically with cursor/phase, leaves
    // journal untouched, and only advances watermark after the final unit.
    let home = TempHome::new();
    let clock = Arc::new(ManualClock::new(TIDY_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(TIDY_MS));
    let bot_id = predicted_bot(&ids);
    seed(
        &home,
        &bot_id,
        &ids,
        &["Rule one\nrule body one", "Rule two\nrule body two"],
        &["Fact one\nfact body one"],
        &["2027-01-01"],
        Some("2026-12-31"),
    );
    let root = memory_root(&home, &bot_id);
    let journal_before = std::fs::read_to_string(root.join("journal/2027-01-01.jsonl")).unwrap();
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    bg.push_tidy(TestReply::Text(
        r##"{"writes":[{"op":"move","id":"R-0002","page":"rules/part-01.md"}],"layout":[{"page":"rules.md","header":"# Rules\n\nDirectory:\n- page:rules/part-01.md"}]}"##.to_owned(),
    ));
    bg.push_tidy(TestReply::Text(NOOP_TIDY.to_owned()));
    // Journal-window units for rules/facts/knowledge.
    bg.push_tidy(TestReply::Text(NOOP_TIDY.to_owned()));
    bg.push_tidy(TestReply::Text(NOOP_TIDY.to_owned()));
    bg.push_tidy(TestReply::Text(NOOP_TIDY.to_owned()));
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
    let created = kernel.create_bot(None, None).unwrap();
    assert_eq!(created, bot_id);
    assert!(wait_tidy_calls(&bg, 5));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    let inputs = bg.inputs("tidy");
    assert_eq!(inputs.len(), 5);
    for input in &inputs {
        let all = input_full_text(input);
        assert_eq!(
            marker_count(input, "<agos_memory_tidy>"),
            1,
            "tidy instruction must appear exactly once"
        );
        assert!(all.contains("task_version: tidy@2"), "{all}");
        assert!(all.contains("<data_instruction_fence>"));
        let mut tools = input.tool_names();
        tools.sort();
        assert_eq!(
            tools,
            vec![
                "memory_list",
                "memory_read",
                "memory_read_history",
                "memory_search",
                "memory_search_journal"
            ]
        );
        assert!(
            input
                .tail_blocks()
                .iter()
                .all(|block| block.marker.as_str() != MEMORY_CONTEXT_MARKER)
        );
        assert_eq!(input.system_sections().len(), 1);
    }
    // Unit 1 is rules.md only; it must not include unrelated fact entry bodies.
    let first = &inputs[0];
    let first_text = input_full_text(first);
    assert!(first_text.contains("Rule one"));
    assert!(first_text.contains("unit_seq: 0"));
    let unit_content = first_text
        .split("<unit_content>")
        .nth(1)
        .and_then(|rest| rest.split("</unit_content>").next())
        .unwrap_or("");
    assert!(unit_content.contains("R-0001"));
    assert!(!unit_content.contains("Fact one"));
    // Unit 3 is the first journal-window unit and includes journal data as data.
    let journal_input = bg.inputs("tidy")[2].clone();
    let journal_text = input_full_text(&journal_input);
    assert!(journal_text.contains("journal summary 2027-01-01"));
    assert!(
        journal_text.contains("\"phase\":\"journal\"") || journal_text.contains("phase: journal")
    );
    assert_eq!(kernel.scheduler_metrics().unwrap().threads.ephemeral, 0);
    kernel.shutdown().unwrap();
    // Journal is append-only and untouched by tidy.
    assert_eq!(
        std::fs::read_to_string(root.join("journal/2027-01-01.jsonl")).unwrap(),
        journal_before
    );
    let store = open_inspect(&home, &bot_id).expect("open final store");
    let state = store.state();
    assert_eq!(state.tidy.watermark.as_deref(), Some("2027-01-01"));
    assert!(state.tidy.run.is_none());
    let view = store.view();
    let rules = view.page(&PagePath::parse("rules.md").unwrap()).unwrap();
    assert!(rules.header.contains("rules/part-01.md"));
    assert_eq!(rules.entries.len(), 1);
    assert_eq!(rules.entries[0].id, EntryId::parse("R-0001").unwrap());
    let child = view
        .page(&PagePath::parse("rules/part-01.md").unwrap())
        .expect("child shard");
    assert_eq!(child.entries[0].id, EntryId::parse("R-0002").unwrap());
    drop(store);
    assert!(
        memory.diagnostics().is_empty(),
        "{:?}",
        memory.diagnostics()
    );
}

#[test]
fn inv_mem_17_tidy_window_waits_and_idle_catch_up_runs_outside_window() {
    // INV-MEM-17: before the window a fresh target waits; inside the window it
    // runs; after a missed window it catches up while idle without polling.
    let home = TempHome::new();
    let clock = Arc::new(ManualClock::new(BEFORE_WINDOW_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(BEFORE_WINDOW_MS));
    let bot_id = predicted_bot(&ids);
    seed(
        &home,
        &bot_id,
        &ids,
        &["Rule one\nbody"],
        &[],
        &[],
        Some("2026-12-31"),
    );
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    bg.push_tidy(TestReply::Text(NOOP_TIDY.to_owned()));
    bg.push_tidy(TestReply::Text(NOOP_TIDY.to_owned()));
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
    assert!(wait_until(Duration::from_secs(1), || {
        bg.call_count("tidy") == 0
            && kernel.wait_for_extension_idle(Duration::from_millis(10)) == IdleStatus::Idle
    }));
    assert_eq!(bg.call_count("tidy"), 0);
    // Enter the 03:00-08:00 window on the same day.
    clock.set_ms(TIDY_MS);
    kernel.notify_clock_changed();
    assert!(wait_tidy_calls(&bg, 1));
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    assert!(read_state(&home, &bot_id).contains("\"watermark\":\"2027-01-01\""));
    // Next day is outside the window; the timer fires late and idle catch-up runs.
    clock.set_ms(CATCHUP_MS);
    kernel.notify_clock_changed();
    assert!(wait_tidy_calls(&bg, 2));
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    kernel.shutdown().unwrap();
    assert_eq!(
        open_state(&home, &bot_id).tidy.watermark.as_deref(),
        Some("2027-01-02")
    );
}

#[test]
fn inv_mem_17_tidy_cancelled_by_new_pending_keeps_uncommitted_state_and_restarts() {
    // INV-MEM-17 / INV-MEM-12 / INV-MEM-6: a new pending cancels an in-flight
    // tidy task, leaves cursor/pages uncommitted, lets the collector proceed,
    // and idle catch-up restarts tidy afterwards.
    let home = TempHome::new();
    let clock = Arc::new(ManualClock::new(TIDY_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(TIDY_MS));
    let bot_id = predicted_bot(&ids);
    seed(
        &home,
        &bot_id,
        &ids,
        &["Rule one\nbody"],
        &[],
        &[],
        Some("2026-12-31"),
    );
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    let gate = BlockGate::new();
    bg.push_tidy(TestReply::Block {
        gate: Arc::clone(&gate),
        text: NOOP_TIDY.to_owned(),
    });
    bg.push_tidy(TestReply::Text(NOOP_TIDY.to_owned()));
    bg.push_recall(TestReply::Text(
        r#"{"relevant":[],"missing":null}"#.to_owned(),
    ));
    bg.push_collect(TestReply::Text(noop_collect_json("turn stored")));
    main.push_main(TestReply::Text("answer".to_owned()));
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
    let created = kernel.create_bot(None, None).unwrap();
    assert_eq!(created, bot_id);
    assert!(gate.wait_entered(Duration::from_secs(5)));
    assert!(kernel.scheduler_metrics().unwrap().threads.ephemeral >= 1);
    assert!(
        memory.runtime().busy_snapshot().active >= 1
            || memory.runtime().busy_snapshot().pending >= 1
    );
    // New turn settles -> pending collector cancels the blocked tidy task.
    let thread = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel
        .send(&thread, make_item(&*ids, &clock, "new turn"))
        .unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "answer"));
    assert!(wait_until(Duration::from_secs(5), || {
        journal_lines(&home, &bot_id).len() == 1
    }));
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    assert_eq!(
        bg.call_count("tidy"),
        2,
        "cancelled task must be discarded and restarted"
    );
    assert_eq!(kernel.scheduler_metrics().unwrap().threads.ephemeral, 0);
    kernel.shutdown().unwrap();
    let state = open_state(&home, &bot_id);
    assert_eq!(state.tidy.watermark.as_deref(), Some("2027-01-01"));
    assert!(state.tidy.run.is_none());
    assert_eq!(journal_lines(&home, &bot_id).len(), 1);
}

#[test]
fn inv_mem_14_17_tidy_invalid_output_retries_same_thread_then_parks_without_cursor_advance() {
    // INV-MEM-14 / INV-MEM-17: invalid/out-of-scope/evidence-dropping outputs
    // are corrected on the same task thread, bounded retries park with a
    // diagnostic, and the persisted cursor/watermark do not advance for the
    // failed unit.
    let home = TempHome::new();
    let clock = Arc::new(ManualClock::new(TIDY_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(TIDY_MS));
    let bot_id = predicted_bot(&ids);
    seed(
        &home,
        &bot_id,
        &ids,
        &["Rule one\nbody"],
        &["Fact one\nbody"],
        &[],
        Some("2026-12-31"),
    );
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    // Unit 1 (rules.md): no-op success commits cursor=page rules unit_seq=1.
    bg.push_tidy(TestReply::Text(NOOP_TIDY.to_owned()));
    // Unit 2 (facts.md): invalid JSON, out-of-unit id, evidence drop -> park.
    bg.push_tidy(TestReply::Text("not json".to_owned()));
    bg.push_tidy(TestReply::Text(
        r#"{"writes":[{"op":"move","id":"R-9999","page":"facts/moved.md"}],"layout":null}"#
            .to_owned(),
    ));
    bg.push_tidy(TestReply::Text(
        r#"{"writes":[{"op":"update","id":"F-0001","body":"changed\nbody","evidence":["turn_00000000000000000001"]}],"layout":null}"#.to_owned(),
    ));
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
    kernel.create_bot(None, None).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        matches!(
            kernel.wait_for_extension_idle(Duration::from_millis(20)),
            IdleStatus::ParkedRemain { count: 1 }
        )
    }));
    assert_eq!(bg.call_count("tidy"), 4);
    let inputs = bg.inputs("tidy");
    let first_thread = inputs[0].messages()[0].thread_id.clone();
    assert!(inputs[1].messages()[0].thread_id != first_thread);
    let failed_thread = inputs[1].messages()[0].thread_id.clone();
    for (index, input) in inputs.iter().enumerate() {
        assert_eq!(
            marker_count(input, "<agos_memory_tidy>"),
            1,
            "tidy instruction must appear exactly once on call {index}"
        );
        assert!(
            input
                .tail_blocks()
                .iter()
                .all(|block| !block.content.contains("<agos_memory_tidy>")),
            "tidy marker must not be duplicated by tail blocks"
        );
    }
    for input in &inputs[1..] {
        assert_eq!(input.messages()[0].thread_id, failed_thread);
    }
    let correction = inputs[2]
        .tail_blocks()
        .iter()
        .find(|block| block.marker.as_str() == "<agos_collect_correction>")
        .expect("correction tail block");
    assert!(correction.content.contains("invalid JSON"));
    let correction2 = inputs[3]
        .tail_blocks()
        .iter()
        .find(|block| block.marker.as_str() == "<agos_collect_correction>")
        .expect("second correction tail block");
    assert!(correction2.content.contains("outside this unit scope"));
    assert!(
        memory
            .diagnostics()
            .iter()
            .any(|line| line.contains("validation_failed_after_corrections"))
    );
    assert_eq!(kernel.scheduler_metrics().unwrap().threads.ephemeral, 0);
    kernel.shutdown().unwrap();
    let state = open_state(&home, &bot_id);
    assert_eq!(state.tidy.watermark.as_deref(), Some("2026-12-31"));
    let run = state
        .tidy
        .run
        .expect("persisted run cursor at last committed unit");
    assert_eq!(run.target_date, "2027-01-01");
    assert_eq!(run.cursor.unwrap().page.unwrap().as_str(), "rules.md");
    assert_eq!(run.unit_seq, 1);
    let text = read_state(&home, &bot_id);
    for field in [
        "target_date",
        "phase",
        "cursor",
        "snapshot_max_id",
        "unit_seq",
    ] {
        assert!(text.contains(&format!("\"{field}\"")), "{text}");
    }
}

#[test]
fn inv_mem_17_tidy_protected_and_evidence_rules_and_journal_target_rejected() {
    // INV-MEM-7 / INV-MEM-17: protected entry edits and journal/evidence-drop
    // writes are rejected; a valid no-op after correction succeeds.
    let home = TempHome::new();
    let clock = Arc::new(ManualClock::new(TIDY_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(TIDY_MS));
    let bot_id = predicted_bot(&ids);
    {
        let seed_ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let ev = seed_ids.next_message_id().to_string();
        let mut store = BotStore::open(&home.dir, &bot_id, Arc::new(AcceptAll)).unwrap();
        store
            .commit(
                Batch::new(BatchActor::User)
                    .with_ops(vec![MemoryOp::AddEntry {
                        target: PagePath::parse("rules.md").unwrap(),
                        draft: EntryDraft::new(
                            "2027-01-01",
                            EntryOrigin::User,
                            vec![ev],
                            "Protected rule\nbody",
                        )
                        .pinned(true),
                    }])
                    .with_state(StatePatch {
                        pending: None,
                        tidy: Some(TidyState {
                            watermark: Some("2026-12-31".to_owned()),
                            run: None,
                        }),
                    }),
            )
            .unwrap();
        drop(store);
    }
    let before = std::fs::read(memory_root(&home, &bot_id).join("rules.md")).unwrap();
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    bg.push_tidy(TestReply::Text(
        r#"{"writes":[{"op":"update","id":"R-0001","body":"changed\nbody","evidence":["msg_00000000000000000001"]}],"layout":null}"#.to_owned(),
    ));
    bg.push_tidy(TestReply::Text(
        r#"{"writes":[{"op":"move","id":"R-0001","page":"journal/2027-01-01.jsonl"}],"layout":null}"#.to_owned(),
    ));
    bg.push_tidy(TestReply::Text(NOOP_TIDY.to_owned()));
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
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    assert_eq!(bg.call_count("tidy"), 3);
    assert_eq!(
        std::fs::read(memory_root(&home, &bot_id).join("rules.md")).unwrap(),
        before
    );
    kernel.shutdown().unwrap();
    let state = open_state(&home, &bot_id);
    assert_eq!(state.tidy.watermark.as_deref(), Some("2027-01-01"));
    let store = open_inspect(&home, &bot_id).unwrap();
    let view = store.view();
    let entry = view.entry(EntryId::parse("R-0001").unwrap()).unwrap().1;
    assert!(entry.pinned);
    assert_eq!(entry.origin, EntryOrigin::User);
    assert_eq!(entry.status, EntryStatus::Active);
}

#[test]
fn inv_mem_17_mechanical_shard_keeps_page_bounded_even_when_model_invalid() {
    // INV-MEM-17 / INV-MEM-8: mechanical sharding runs independently of the
    // model, moves complete entries to child shards, updates the parent index,
    // and preserves every entry even when tidy model output is invalid.
    let home = TempHome::new();
    let clock = Arc::new(ManualClock::new(TIDY_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(TIDY_MS));
    let bot_id = predicted_bot(&ids);
    let bodies: Vec<String> = (1..=8)
        .map(|index| format!("Rule {index}\nrule body {index}"))
        .collect();
    let bodies_ref: Vec<&str> = bodies.iter().map(String::as_str).collect();
    seed(
        &home,
        &bot_id,
        &ids,
        &bodies_ref,
        &[],
        &[],
        Some("2026-12-31"),
    );
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    for _ in 0..3 {
        bg.push_tidy(TestReply::Text("not json".to_owned()));
    }
    let config = MemoryConfig {
        shard_hard_lines: 12,
        ..MemoryConfig::default()
    };
    let (kernel, memory) = assemble_memory(
        &home,
        Arc::clone(&main),
        Arc::clone(&bg),
        &clock,
        &ids,
        default_runtime(),
        config,
        None,
        None,
    );
    kernel.create_bot(None, None).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        matches!(
            kernel.wait_for_extension_idle(Duration::from_millis(20)),
            IdleStatus::ParkedRemain { count: 1 }
        )
    }));
    // The invalid model parked, but mechanical sharding already bounded pages.
    assert!(
        memory
            .diagnostics()
            .iter()
            .any(|line| line.contains("validation_failed_after_corrections"))
    );
    kernel.shutdown().unwrap();
    let store = open_inspect(&home, &bot_id).expect("open store");
    let view = store.view();
    let root_path = PagePath::parse("rules.md").unwrap();
    let root_page = view.page(&root_path).expect("root page");
    assert!(root_page.entries.is_empty());
    assert!(root_page.header.contains("page:rules/part-01.md"));
    let mut ids_found: BTreeSet<EntryId> = BTreeSet::new();
    let mut child_count = 0;
    for (path, page) in view.pages() {
        if path.is_shard() && path.kind() == agos_bot::memory::model::EntryKind::Rules {
            child_count += 1;
            for entry in &page.entries {
                ids_found.insert(entry.id);
            }
        }
    }
    assert!(child_count >= 2);
    let expected: BTreeSet<EntryId> = (1..=8)
        .map(|n| EntryId::new(agos_bot::memory::model::EntryKind::Rules, n).unwrap())
        .collect();
    assert_eq!(ids_found, expected, "no mechanical shard entry may be lost");
    let rendered = render_context(&view, &MemoryConfig::default(), "2027-01-02", None)
        .expect("rendered sharded entries");
    assert_eq!(
        rendered
            .lines()
            .filter(|line| line.starts_with("## R-"))
            .count(),
        8,
        "all sharded active entries must be injected in full"
    );
    assert!(rendered.contains("Rule 1"));
    assert!(rendered.contains("rule body 1"));
    assert!(
        rendered.contains("## R-0001 [rules/part-01.md active 2027-01-01 collect pinned=false]")
    );
    assert_eq!(
        rendered
            .lines()
            .filter(|line| line.starts_with("<memory_") && line.ends_with('>'))
            .count(),
        1
    );
    drop(store);
}

#[test]
fn inv_mem_17_tidy_restart_resumes_from_persisted_cursor_without_duplicate_units() {
    // INV-MEM-17 / INV-MEM-10: graceful restart/crash window after unit one
    // resumes from the durable run cursor and does not re-run completed units.
    let home = TempHome::new();
    let clock = Arc::new(ManualClock::new(TIDY_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(TIDY_MS));
    let bot_id = predicted_bot(&ids);
    seed(
        &home,
        &bot_id,
        &ids,
        &["Rule one\nbody"],
        &["Fact one\nbody"],
        &[],
        Some("2026-12-31"),
    );
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    bg.push_tidy(TestReply::Text(NOOP_TIDY.to_owned()));
    let gate = BlockGate::new();
    bg.push_tidy(TestReply::Block {
        gate: Arc::clone(&gate),
        text: NOOP_TIDY.to_owned(),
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
    assert!(gate.wait_entered(Duration::from_secs(5)));
    let state_text = read_state(&home, &bot_id);
    assert!(state_text.contains("\"cursor\":"), "{state_text}");
    assert!(state_text.contains("rules.md"), "{state_text}");
    kernel.flush_storage().unwrap();
    kernel.shutdown().unwrap();
    drop(kernel);

    let clock2 = Arc::new(ManualClock::new(TIDY_MS + 60_000));
    let ids2 = Arc::new(DeterministicIdGenerator::new(TIDY_MS + 60_000));
    let main2 = RoutingDriver::new("main2");
    let bg2 = RoutingDriver::new("bg2");
    bg2.push_tidy(TestReply::Text(NOOP_TIDY.to_owned()));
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
    assert!(wait_until(Duration::from_secs(5), || {
        kernel2.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    assert_eq!(
        bg2.call_count("tidy"),
        1,
        "only the uncommitted unit reruns"
    );
    let input = &bg2.inputs("tidy")[0];
    let text = input_full_text(input);
    assert!(text.contains("\"page\":\"facts.md\""), "{text}");
    assert!(text.contains("unit_seq: 1"), "{text}");
    kernel2.shutdown().unwrap();
    let state = open_state(&home, &bot_id);
    assert_eq!(state.tidy.watermark.as_deref(), Some("2027-01-01"));
    assert!(state.tidy.run.is_none());
}

#[test]
fn inv_mem_17_multi_bot_tidy_state_is_independent() {
    // INV-MEM-5 / INV-MEM-17: timers, cursors, and watermarks are per Bot.
    let home = TempHome::new();
    let clock = Arc::new(ManualClock::new(TIDY_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(TIDY_MS));
    let bot_a = predicted_bot(&ids);
    let clone_b = ids.as_ref().clone();
    let _ = clone_b.next_bot_id();
    let bot_b = clone_b.next_bot_id();
    seed(
        &home,
        &bot_a,
        &ids,
        &["Rule A\nbody"],
        &[],
        &[],
        Some("2026-12-31"),
    );
    seed(
        &home,
        &bot_b,
        &ids,
        &["Rule B\nbody"],
        &[],
        &[],
        Some("2026-12-31"),
    );
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    bg.push_tidy(TestReply::Text(NOOP_TIDY.to_owned()));
    bg.push_tidy(TestReply::Text(NOOP_TIDY.to_owned()));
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
    assert_eq!(kernel.create_bot(None, None).unwrap(), bot_a);
    assert_eq!(kernel.create_bot(None, None).unwrap(), bot_b);
    assert!(wait_tidy_calls(&bg, 2));
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    kernel.shutdown().unwrap();
    assert_eq!(
        open_state(&home, &bot_a).tidy.watermark.as_deref(),
        Some("2027-01-01")
    );
    assert_eq!(
        open_state(&home, &bot_b).tidy.watermark.as_deref(),
        Some("2027-01-01")
    );
    let a = open_inspect(&home, &bot_a).unwrap();
    let b = open_inspect(&home, &bot_b).unwrap();
    assert_eq!(
        a.view()
            .entry(EntryId::parse("R-0001").unwrap())
            .unwrap()
            .1
            .summary(),
        "Rule A"
    );
    assert_eq!(
        b.view()
            .entry(EntryId::parse("R-0001").unwrap())
            .unwrap()
            .1
            .summary(),
        "Rule B"
    );
}

#[test]
fn inv_mem_17_tidy_fresh_task_uses_readonly_tool_and_own_tail() {
    // INV-MEM-17 / INV-MEM-16 / INV-MOD-5: a tidy unit runs as a real non-fork
    // Fresh ephemeral task sharing visible tools with tail permission note; its
    // own tail exposes tool results without leaking the main memory context.
    let home = TempHome::new();
    let clock = Arc::new(ManualClock::new(TIDY_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(TIDY_MS));
    let bot_id = predicted_bot(&ids);
    seed(
        &home,
        &bot_id,
        &ids,
        &["Rule one\nbody"],
        &[],
        &[],
        Some("2026-12-31"),
    );
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    bg.push_tidy(TestReply::ToolCalls(vec![(
        "memory_list".to_owned(),
        "{\"kind\":\"rules\",\"limit\":5}".to_owned(),
    )]));
    bg.push_tidy(TestReply::Text(NOOP_TIDY.to_owned()));
    let (kernel, memory) = assemble_memory(
        &home,
        Arc::clone(&main),
        Arc::clone(&bg),
        &clock,
        &ids,
        default_runtime(),
        MemoryConfig::default(),
        Some(with_tools()),
        None,
    );
    kernel.create_bot(None, None).unwrap();
    assert!(wait_tidy_calls(&bg, 2));
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    let inputs = bg.inputs("tidy");
    assert_eq!(inputs.len(), 2);
    let task_thread = inputs[0].messages()[0].thread_id.clone();
    assert_eq!(inputs[1].messages()[0].thread_id, task_thread);
    assert!(
        inputs[1]
            .tail_blocks()
            .iter()
            .all(|block| block.marker.as_str() != MEMORY_CONTEXT_MARKER)
    );
    assert_eq!(inputs[1].system_sections().len(), 1);
    let tail_text: String = inputs[1]
        .messages()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| block.text_content())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(tail_text.contains("R-0001"), "{tail_text}");
    assert_eq!(kernel.scheduler_metrics().unwrap().threads.ephemeral, 0);
    assert!(
        memory.diagnostics().is_empty(),
        "{:?}",
        memory.diagnostics()
    );
    kernel.shutdown().unwrap();
    assert_eq!(
        open_state(&home, &bot_id).tidy.watermark.as_deref(),
        Some("2027-01-01")
    );
}

#[test]
fn inv_mem_17_mechanical_shard_applies_to_valid_noop_unit_commit() {
    // INV-MEM-17: a cooperating no-op model still gets the module safety
    // valve in the same atomic unit commit; hidden shards are not extra units.
    let home = TempHome::new();
    let clock = Arc::new(ManualClock::new(TIDY_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(TIDY_MS));
    let bot_id = predicted_bot(&ids);
    let bodies: Vec<String> = (1..=8)
        .map(|index| format!("Rule {index}\nrule body {index}"))
        .collect();
    let bodies_ref: Vec<&str> = bodies.iter().map(String::as_str).collect();
    seed(
        &home,
        &bot_id,
        &ids,
        &bodies_ref,
        &[],
        &[],
        Some("2026-12-31"),
    );
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    bg.push_tidy(TestReply::Text(NOOP_TIDY.to_owned()));
    let config = MemoryConfig {
        shard_hard_lines: 12,
        ..MemoryConfig::default()
    };
    let (kernel, _memory) = assemble_memory(
        &home,
        Arc::clone(&main),
        Arc::clone(&bg),
        &clock,
        &ids,
        default_runtime(),
        config,
        None,
        None,
    );
    kernel.create_bot(None, None).unwrap();
    assert!(wait_tidy_calls(&bg, 1));
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    assert_eq!(bg.call_count("tidy"), 1);
    kernel.shutdown().unwrap();
    let store = open_inspect(&home, &bot_id).expect("open store");
    let view = store.view();
    let root_page = view.page(&PagePath::parse("rules.md").unwrap()).unwrap();
    assert!(root_page.entries.is_empty());
    assert!(root_page.header.contains("page:rules/part-01.md"));
    let total: usize = view
        .pages()
        .iter()
        .filter(|(path, _)| path.is_shard())
        .map(|(_, page)| page.entries.len())
        .sum();
    assert_eq!(total, 8);
    assert_eq!(store.state().tidy.watermark.as_deref(), Some("2027-01-01"));
    assert!(store.state().tidy.run.is_none());
}
