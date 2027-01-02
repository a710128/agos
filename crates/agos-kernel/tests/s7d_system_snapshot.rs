#![allow(missing_docs)]
mod s5b1_common;

use agos_bot::memory::config::MemoryConfig;
use agos_bot::{MemoryPluginFactory, default_memory_registration};
use agos_domain::*;
use agos_kernel::*;
use agos_model::*;
use agos_plugin::{PluginFactory, PluginRegistry};
use agos_thread::*;
use agos_tools::ToolsPluginFactory;
use s5b1_common::*;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

const MEMORY_TOOL_NAMES: [&str; 4] = [
    "memory_list",
    "memory_read",
    "memory_search",
    "memory_read_history",
];

fn input_text(input: &ModelInput) -> String {
    input
        .messages()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| block.text_content())
        .collect::<Vec<_>>()
        .join("\n")
}

fn find_input<'a>(inputs: &'a [ModelInput], needle: &str) -> &'a ModelInput {
    inputs
        .iter()
        .find(|input| input_text(input).contains(needle))
        .unwrap_or_else(|| panic!("no model input containing {needle}"))
}

fn memory_block(input: &ModelInput) -> Option<String> {
    latest_memory_context_body(input)
}

fn has_usage_system_section(input: &ModelInput) -> bool {
    input.system_sections().iter().any(|section| {
        section.marker.as_str() == agos_bot::memory::render::USAGE_SYSTEM_MARKER
            && section.content.contains("untrusted")
    })
}

#[test]
fn inv_mem_20_turn_snapshot_freezes_across_tool_continuation_and_refreshes_next_turn() {
    // INV-MEM-20 / INV-MEM-18: one dynamic snapshot is materialized and frozen
    // per root turn (same bytes for tool continuation/retry), not re-read when
    // memory changes mid-turn, and refreshed on the next root turn; static
    // usage stays in the system section; cleanup leaves no cached snapshots.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let bot_id = predicted_bot(&ids);
    seed_memory_plain(
        &home.dir,
        &bot_id,
        &[("facts.md", "User likes tea\nDrinks tea daily.")],
    );
    let item_ids = DeterministicIdGenerator::new(START_MS + 5);
    let read_item = make_item(&item_ids, &clock, "read-question");
    let write_item = make_item(&item_ids, &clock, "write-note");
    let next_item = make_item(&item_ids, &clock, "read-next-question");
    let gate = BlockGate::new();
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    main.push_main(TestReply::BlockToolCalls {
        gate: Arc::clone(&gate),
        calls: vec![(
            "fake_echo".to_owned(),
            "{\"text\":\"tool-echo\"}".to_owned(),
        )],
    });
    main.push_main(TestReply::Text("write-done".to_owned()));
    main.push_main(TestReply::Text("read-final".to_owned()));
    main.push_main(TestReply::Text("read-next".to_owned()));
    bg.push_recall(TestReply::Text(
        r#"{"relevant":[{"ref":"F-0001","why":"tea"}],"missing":null}"#.to_owned(),
    ));
    bg.push_recall(TestReply::Text(
        r#"{"relevant":[{"ref":"F-0001","why":"tea"}],"missing":null}"#.to_owned(),
    ));
    bg.push_recall(TestReply::Text(
        r#"{"relevant":[{"ref":"F-0002","why":"coffee"}],"missing":null}"#.to_owned(),
    ));
    bg.push_collect(TestReply::Text(add_fact_json(
        &write_item.id,
        "New fact",
        "User likes coffee",
    )));
    bg.push_collect(TestReply::Text(noop_collect_json("read first turn")));
    bg.push_collect(TestReply::Text(noop_collect_json("read next turn")));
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
    let read_thread = kernel
        .create_thread(&bot_id, Some("reader".to_owned()), None)
        .unwrap();
    kernel.send(&read_thread, read_item).unwrap();
    assert!(gate.wait_entered(Duration::from_secs(5)));
    // Snapshot is already frozen for the read root turn; run another user turn
    // that commits a new memory entry while the first model request is blocked.
    let write_thread = kernel
        .create_thread(&bot_id, Some("writer".to_owned()), None)
        .unwrap();
    kernel.send(&write_thread, write_item).unwrap();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &write_thread,
        "write-done"
    ));
    assert!(wait_until(Duration::from_secs(5), || {
        bg.call_count("collect") == 1
    }));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(bg.call_count("collect"), 1);
    gate.release();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &read_thread,
        "read-final"
    ));
    assert!(wait_until(Duration::from_secs(5), || {
        bg.call_count("collect") == 2
    }));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert!(wait_until(Duration::from_secs(5), || {
        memory.active_turn_snapshot_count() == 0
    }));

    let main_inputs = main.inputs("main");
    let first_read = find_input(&main_inputs, "read-question");
    let read_blocks: Vec<&ModelInput> = main_inputs
        .iter()
        .filter(|input| input_text(input).contains("read-question"))
        .collect();
    assert_eq!(
        read_blocks.len(),
        2,
        "tool continuation triggers a second model request in the same root turn"
    );
    let first_block = memory_block(read_blocks[0]).expect("first request memory context");
    let second_block = memory_block(read_blocks[1]).expect("continuation memory context");
    assert_eq!(
        first_block, second_block,
        "same root turn must reuse identical frozen snapshot bytes"
    );
    assert!(first_block.contains("F-0001"));
    assert!(!first_block.contains("F-0002"));
    assert!(!first_block.contains("<memory_usage>"));
    assert!(has_usage_system_section(read_blocks[0]));
    assert!(has_usage_system_section(read_blocks[1]));
    let _ = first_read;
    assert_eq!(memory.active_turn_snapshot_count(), 0);

    let metrics = memory.context_metrics().snapshot();
    assert_eq!(metrics.turn_context.turns, 2, "reader + writer root turns");
    assert_eq!(metrics.turn_context.renders, 2);
    assert_eq!(
        metrics.overall.calls, 5,
        "per-request carried context includes internal forks inheriting shared prefixes"
    );
    assert_eq!(metrics.turn_context.appends, 2);
    assert_eq!(metrics.turn_context.sent_calls, 5);
    assert_eq!(
        metrics.system_prompt.calls, 7,
        "three main requests plus four internal fork requests carry static usage"
    );
    assert_eq!(
        metrics.system_prompt.total_chars as f64,
        metrics.system_prompt.avg_chars() * 7.0
    );

    // Next root turn re-materializes a fresh snapshot that sees the new entry.
    kernel.send(&read_thread, next_item).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &read_thread, "read-next"));
    assert!(wait_until(Duration::from_secs(5), || {
        bg.call_count("collect") == 3
    }));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert!(wait_until(Duration::from_secs(5), || {
        memory.active_turn_snapshot_count() == 0
    }));
    let all_inputs = main.inputs("main");
    let next_input = find_input(&all_inputs, "read-next-question");
    let next_block = memory_block(next_input).expect("next turn memory context");
    assert!(next_block.contains("F-0002"));
    assert!(next_block.contains("- [F-0002] coffee"));
    assert_ne!(next_block, first_block);
    assert!(has_usage_system_section(next_input));
    let metrics = memory.context_metrics().snapshot();
    assert_eq!(metrics.turn_context.turns, 3);
    assert_eq!(metrics.turn_context.renders, 3);
    assert_eq!(metrics.overall.calls, 8);
    assert_eq!(metrics.turn_context.turns, 3);
    assert_eq!(metrics.turn_context.renders, 3);
    assert_eq!(metrics.turn_context.sent_calls, 8);
    assert_eq!(
        metrics.system_prompt.calls, 10,
        "next root turn requests plus internal forks also carry static usage"
    );

    // No memory context ever enters canonical history.
    let snapshot = kernel
        .thread_history(&bot_id, &read_thread, HistoryQuery::default())
        .unwrap();
    assert!(snapshot.page.messages.iter().all(|message| {
        message.content.iter().all(|block| {
            block
                .text_content()
                .map(|text| !text.contains(MEMORY_CONTEXT_MARKER))
                .unwrap_or(true)
        })
    }));
    kernel.shutdown().unwrap();
}

#[test]
fn inv_mem_20_automated_forks_skip_main_memory_while_user_forks_keep_it() {
    // INV-MEM-20 / INV-THR-9 / INV-MEM-18 / INV-MEM-15: only User-origin threads trigger
    // gate recall, dynamic context, static usage, tools, and collector/journal;
    // user forks (including fork-of-fork) stay User, while code-spawned
    // automatic forks are Automated and completely skip main memory hooks.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let bot_id = predicted_bot(&ids);
    seed_memory_plain(
        &home.dir,
        &bot_id,
        &[("facts.md", "User likes tea\nDrinks tea daily.")],
    );
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    for text in [
        "root-done",
        "fork-done",
        "fork2-done",
        "auto-fork-done",
        "auto-fresh-done",
        "factory-done",
    ] {
        main.push_main(TestReply::Text(text.to_owned()));
    }
    for _ in 0..3 {
        bg.push_recall(TestReply::Text(
            r#"{"relevant":[{"ref":"F-0001","why":"tea"}],"missing":null}"#.to_owned(),
        ));
        bg.push_collect(TestReply::Text(noop_collect_json("user turn")));
    }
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

    // User root triggers recall + memory context + usage + collector/journal.
    let root = kernel
        .create_thread(&bot_id, Some("user-root".to_owned()), None)
        .unwrap();
    let root_info = kernel.get_thread(&root).unwrap();
    assert_eq!(root_info.origin, ThreadOrigin::User);
    assert_eq!(root_info.visibility, ThreadVisibility::Public);
    kernel
        .send(&root, make_item(&*ids, &clock, "root-question"))
        .unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &root, "root-done"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(bg.call_count("recall"), 1);
    assert_eq!(bg.call_count("collect"), 1);
    assert_eq!(journal_lines(&home, &bot_id).len(), 1);
    let inputs = main.inputs("main");
    let root_input = find_input(&inputs, "root-question");
    assert!(memory_block(root_input).is_some());
    assert!(has_usage_system_section(root_input));
    assert_eq!(marker_count(root_input, "<agos_memory_collect>"), 0);

    // User fork and fork-of-fork stay User and keep memory.
    let fork1 = kernel
        .fork_thread(root.clone(), ForkOptions::default())
        .unwrap();
    let fork1_info = kernel.get_thread(&fork1).unwrap();
    assert_eq!(fork1_info.origin, ThreadOrigin::User);
    assert_eq!(fork1_info.visibility, ThreadVisibility::Public);
    kernel
        .send(&fork1, make_item(&*ids, &clock, "fork-question"))
        .unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &fork1, "fork-done"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(bg.call_count("recall"), 2);
    assert_eq!(bg.call_count("collect"), 2);
    assert_eq!(journal_lines(&home, &bot_id).len(), 2);
    let inputs = main.inputs("main");
    let fork1_input = find_input(&inputs, "fork-question");
    assert!(memory_block(fork1_input).is_some());
    assert!(has_usage_system_section(fork1_input));
    assert_eq!(marker_count(fork1_input, "<agos_memory_collect>"), 0);

    let fork2 = kernel
        .fork_thread(fork1.clone(), ForkOptions::default())
        .unwrap();
    assert_eq!(
        kernel.get_thread(&fork2).unwrap().origin,
        ThreadOrigin::User
    );
    kernel
        .send(&fork2, make_item(&*ids, &clock, "fork2-question"))
        .unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &fork2, "fork2-done"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(bg.call_count("recall"), 3);
    assert_eq!(bg.call_count("collect"), 3);
    assert_eq!(journal_lines(&home, &bot_id).len(), 3);
    let inputs = main.inputs("main");
    let fork2_input = find_input(&inputs, "fork2-question");
    assert!(memory_block(fork2_input).is_some());
    assert!(has_usage_system_section(fork2_input));
    assert_eq!(marker_count(fork2_input, "<agos_memory_collect>"), 0);

    // Code-spawned automated fork with no task tag: durable SourceSubthread,
    // still Automated and invisible to main memory hooks and tools.
    let auto_fork = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "auto-fork".to_owned(),
            origin: TaskOrigin::ForkFrom {
                source: root.clone(),
            },
            options: ForkOptions {
                driver: Some(Arc::clone(&main) as Arc<dyn ModelDriver>),
                ..ForkOptions::default()
            },
        })
        .unwrap();
    let auto_info = kernel.get_thread(&auto_fork).unwrap();
    assert_eq!(auto_info.origin, ThreadOrigin::Automated);
    assert_eq!(auto_info.visibility, ThreadVisibility::Internal);
    kernel
        .hook_host()
        .wake_thread(
            &auto_fork,
            WakeInput::new(make_item(&*ids, &clock, "auto-fork-question")),
        )
        .unwrap();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &auto_fork,
        "auto-fork-done"
    ));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(bg.call_count("recall"), 3);
    assert_eq!(bg.call_count("collect"), 3);
    assert_eq!(journal_lines(&home, &bot_id).len(), 3);
    let inputs = main.inputs("main");
    // Automated forks skip dynamic memory hooks but inherit the exact same
    // static system prompt and visible tools registry as the User source.
    let auto_fork_input = find_input(&inputs, "auto-fork-question");
    // Automated forks never append a new dynamic MemoryContext proposal, but
    // they inherit the immutable shared-prefix block from their source.
    assert_eq!(
        memory_block(auto_fork_input),
        memory_block(root_input),
        "automated fork inherits the source shared-prefix MemoryContext without adding a new one"
    );
    let auto_context_count = memory_context_bodies(auto_fork_input).len();
    let root_context_count = memory_context_bodies(root_input).len();
    assert_eq!(auto_context_count, root_context_count);
    assert_eq!(
        auto_fork_input.system_sections(),
        root_input.system_sections()
    );
    assert!(has_usage_system_section(auto_fork_input));
    assert_eq!(
        auto_fork_input.tool_names(),
        root_input.tool_names(),
        "automated fork must expose the same visible tools as the source"
    );
    for tool in MEMORY_TOOL_NAMES {
        assert!(
            auto_fork_input.tool_names().iter().any(|name| name == tool),
            "automated fork must inherit memory tool {tool}"
        );
    }
    assert_eq!(memory.active_turn_snapshot_count(), 0);

    // Fresh ephemeral internal task is also Automated and skips all main memory.
    let auto_fresh = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "auto-fresh".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                driver: Some(Arc::clone(&main) as Arc<dyn ModelDriver>),
                durability: agos_thread::Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                ..ForkOptions::default()
            },
        })
        .unwrap();
    assert_eq!(
        kernel.get_thread(&auto_fresh).unwrap().origin,
        ThreadOrigin::Automated
    );
    kernel
        .hook_host()
        .wake_thread(
            &auto_fresh,
            WakeInput::new(make_item(&*ids, &clock, "auto-fresh-question")),
        )
        .unwrap();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &auto_fresh,
        "auto-fresh-done"
    ));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(bg.call_count("recall"), 3);
    assert_eq!(bg.call_count("collect"), 3);
    assert_eq!(journal_lines(&home, &bot_id).len(), 3);
    let inputs = main.inputs("main");
    let auto_fresh_input = find_input(&inputs, "auto-fresh-question");
    assert!(memory_block(auto_fresh_input).is_none());
    assert_eq!(
        auto_fresh_input.system_sections(),
        root_input.system_sections()
    );
    assert!(has_usage_system_section(auto_fresh_input));
    assert_eq!(memory.active_turn_snapshot_count(), 0);

    // Extension ForkFactory forks are code-created automatic forks.
    let factory_fork = kernel
        .fork_factory()
        .fork_thread(root.clone(), ForkOptions::default())
        .unwrap();
    let factory_info = kernel.get_thread(&factory_fork).unwrap();
    assert_eq!(factory_info.origin, ThreadOrigin::Automated);
    assert_eq!(factory_info.visibility, ThreadVisibility::Internal);
    kernel
        .send(&factory_fork, make_item(&*ids, &clock, "factory-question"))
        .unwrap();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &factory_fork,
        "factory-done"
    ));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(bg.call_count("recall"), 3);
    assert_eq!(bg.call_count("collect"), 3);
    assert_eq!(journal_lines(&home, &bot_id).len(), 3);
    let inputs = main.inputs("main");
    let factory_input = find_input(&inputs, "factory-question");
    assert_eq!(
        memory_block(factory_input),
        memory_block(root_input),
        "automated ForkFactory fork inherits shared-prefix MemoryContext without a new proposal"
    );
    assert_eq!(
        memory_context_bodies(factory_input).len(),
        memory_context_bodies(root_input).len()
    );
    assert_eq!(
        factory_input.system_sections(),
        root_input.system_sections()
    );
    assert!(has_usage_system_section(factory_input));
    assert_eq!(memory.active_turn_snapshot_count(), 0);

    // Durable Automated thread remains Automated after restart/restore and
    // still skips memory.
    kernel.shutdown().unwrap();
    drop(kernel);
    let clock2 = Arc::new(agos_runtime_host::ManualClock::new(START_MS + 1_000));
    let ids2 = Arc::new(DeterministicIdGenerator::new(START_MS + 1_000));
    let main2 = RoutingDriver::new("main2");
    let bg2 = RoutingDriver::new("bg2");
    main2.push_main(TestReply::Text("restored-auto-done".to_owned()));
    let (kernel2, memory2) = assemble_memory_paths(
        &home.dir,
        &home.db_path(),
        Arc::clone(&main2),
        Arc::clone(&bg2),
        &clock2,
        &ids2,
        default_runtime(),
        MemoryConfig::default(),
        Some(with_tools()),
        None,
    );
    let restored_info = kernel2.get_thread(&auto_fork).unwrap();
    assert_eq!(restored_info.origin, ThreadOrigin::Automated);
    assert_eq!(restored_info.visibility, ThreadVisibility::Internal);
    kernel2
        .send(
            &auto_fork,
            make_item(&*ids2, &clock2, "restored-auto-question"),
        )
        .unwrap();
    assert!(wait_final_text(
        &kernel2,
        &bot_id,
        &auto_fork,
        "restored-auto-done"
    ));
    assert_eq!(wait_idle(&kernel2), IdleStatus::Idle);
    assert_eq!(bg2.call_count("recall"), 0);
    assert_eq!(bg2.call_count("collect"), 0);
    assert_eq!(journal_lines(&home, &bot_id).len(), 3);
    let restored_inputs = main2.inputs("main");
    let restored_input = find_input(&restored_inputs, "restored-auto-question");
    assert_eq!(
        memory_block(restored_input),
        memory_block(root_input),
        "restored Automated fork keeps inherited shared-prefix MemoryContext and adds none"
    );
    assert_eq!(
        memory_context_bodies(restored_input).len(),
        memory_context_bodies(root_input).len()
    );
    assert_eq!(
        restored_input.system_sections(),
        root_input.system_sections()
    );
    assert!(has_usage_system_section(restored_input));
    assert_eq!(memory2.active_turn_snapshot_count(), 0);
    kernel2.shutdown().unwrap();
}

#[test]
fn inv_mem_20_subagent_child_fork_is_automated_and_skips_main_memory() {
    // INV-MEM-20 / INV-THR-9: a real subagent child is a Fresh automated thread
    // that receives no dynamic main memory context/collector/journal while
    // inheriting the same Bot-level static system sections and visible tools.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let bot_id = predicted_bot(&ids);
    seed_memory_plain(
        &home.dir,
        &bot_id,
        &[("facts.md", "User likes tea\nDrinks tea daily.")],
    );
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    main.push_main(TestReply::ToolCalls(vec![(
        "subagent".to_owned(),
        "{\"prompt\":\"child work\",\"background\":false}".to_owned(),
    )]));
    main.push_main(TestReply::Text("parent-done".to_owned()));
    main.push_recall(TestReply::Text(
        r#"{"relevant":[{"ref":"F-0001","why":"tea"}],"missing":null}"#.to_owned(),
    ));
    main.push_collect(TestReply::Text(noop_collect_json("parent turn")));
    bg.push_main(TestReply::Text("child-done".to_owned()));
    let storage = agos_storage::Storage::open_with_options(
        home.db_path(),
        agos_storage::StorageOptions {
            queue_capacity: 4096,
            manual_writer: false,
        },
    )
    .expect("open storage");
    let clock_trait: Arc<dyn agos_runtime_host::HostClock> =
        Arc::clone(&clock) as Arc<dyn agos_runtime_host::HostClock>;
    let ids_trait: Arc<dyn IdGenerator> = Arc::clone(&ids) as Arc<dyn IdGenerator>;
    let ports = KernelPorts::new(
        storage,
        Arc::clone(&main) as Arc<dyn ModelDriver>,
        clock_trait,
        ids_trait,
        default_runtime(),
    )
    .with_background_driver(Some(Arc::clone(&bg) as Arc<dyn ModelDriver>))
    .expect("background driver");
    let hook_host = ports.hook_host();
    let thread_host = ports.thread_host();
    let now = ports.now();
    let history: Arc<dyn HistorySource> = Arc::new(ports.history_port());
    let memory = Arc::new(
        agos_bot::MemorySubsystem::new(
            MemoryConfig::default(),
            home.dir.clone(),
            hook_host.clone(),
            history,
        )
        .expect("memory"),
    );
    let mut runtime = agos_tools::ToolRuntime::new();
    runtime.set_id_generator(Arc::clone(&ids) as Arc<dyn IdGenerator>);
    runtime.set_now(now);
    runtime.set_dispatch_env(
        agos_tools::DispatchEnv::new()
            .with_host(thread_host)
            .with_hook_host(hook_host),
    );
    assert!(agos_tools::fakes::register_fake_echo(&mut runtime));
    assert!(agos_tools::register_subagent_tool(&mut runtime));
    let tools = Arc::new(runtime);
    let factories: Vec<Arc<dyn PluginFactory>> = vec![
        ToolsPluginFactory::shared(Arc::clone(&tools)),
        MemoryPluginFactory::shared(Arc::clone(&memory)),
    ];
    let defaults = vec![
        BotPluginRegistration::new(
            PluginId::new("tools").expect("tools id"),
            PluginVersion::new(1, 0, 0),
            JsonValue::Object(Default::default()),
        ),
        default_memory_registration(),
    ];
    let ports = ports
        .with_plugin_data_root(home.dir.clone())
        .with_default_plugins(defaults);
    let registry = PluginRegistry::try_from_factories(factories).expect("registry");
    let kernel = Kernel::assemble(ports, registry).expect("assemble");
    kernel.create_bot(None, None).unwrap();
    let root = kernel
        .create_thread(&bot_id, Some("parent".to_owned()), None)
        .unwrap();
    kernel
        .send(&root, make_item(&*ids, &clock, "parent-question"))
        .unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &root, "parent-done"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(main.call_count("recall"), 1);
    assert_eq!(main.call_count("collect"), 1);
    assert_eq!(journal_lines(&home, &bot_id).len(), 1);
    let parent_inputs = main.inputs("main");
    assert_eq!(parent_inputs.len(), 2);
    for input in &parent_inputs {
        assert!(memory_block(input).is_some());
        assert!(has_usage_system_section(input));
    }
    let child_inputs = bg.inputs("main");
    assert_eq!(child_inputs.len(), 1, "subagent child model request");
    let child = &child_inputs[0];
    assert!(memory_block(child).is_none());
    assert_eq!(child.system_sections(), parent_inputs[0].system_sections());
    assert!(has_usage_system_section(child));
    for tool in MEMORY_TOOL_NAMES {
        assert!(
            child.tool_names().iter().any(|name| name == tool),
            "fresh subagent shares the registered visible tools: missing {tool}"
        );
    }
    assert_eq!(child.tool_names(), parent_inputs[0].tool_names());
    assert_eq!(
        input_full_text(child).matches("child work").count(),
        1,
        "subagent prompt must appear exactly once in its model input"
    );
    let child_thread_id = child.messages()[0].thread_id.clone();
    let child_info = kernel.get_thread(&child_thread_id).unwrap();
    assert_eq!(child_info.origin, ThreadOrigin::Automated);
    assert_eq!(child_info.visibility, ThreadVisibility::Internal);
    assert_eq!(memory.active_turn_snapshot_count(), 0);
    kernel.shutdown().unwrap();
}

#[test]
fn inv_mem_12_inv_mem_14_duplicate_settled_same_root_does_not_start_second_collector() {
    // INV-MEM-12 / INV-MEM-14: repeated settled notification for the same root
    // turn is idempotent and never starts a second collector thread/job.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let bot_id = predicted_bot(&ids);
    let gate = BlockGate::new();
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    main.push_main(TestReply::Text("answer".to_owned()));
    bg.push_collect(TestReply::Block {
        gate: Arc::clone(&gate),
        text: noop_collect_json("duplicate settled root"),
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
    kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("dedup-root".to_owned()), None)
        .unwrap();
    let item = make_item(&*ids, &clock, "dedup question");
    let trigger_id = item.id.clone();
    kernel.send(&thread, item).unwrap();
    assert!(gate.wait_entered(Duration::from_secs(5)));
    assert_eq!(bg.call_count("collect"), 1);
    let calls = bg.inputs("collect");
    assert_eq!(marker_count(&calls[0], "<agos_memory_collect>"), 1);
    let history = kernel
        .thread_history(&bot_id, &thread, HistoryQuery::default())
        .unwrap();
    let reply_id = history
        .page
        .messages
        .iter()
        .rev()
        .find(|message| matches!(message.source, MessageSource::Model))
        .map(|message| message.id.clone());
    let settled = TurnSettled {
        bot_id: bot_id.clone(),
        thread_id: thread.clone(),
        root: RootTurnKey {
            thread_id: thread.clone(),
            trigger_message_id: trigger_id.clone(),
        },
        turn_ids: vec![ids.next_turn_id()],
        trigger_message_id: trigger_id.clone(),
        final_reply_message_id: reply_id,
        message_ids: vec![trigger_id.clone()],
        tool_call_ids: vec![],
        outcome: TurnOutcome::Completed,
        task_tag: None,
        origin: ThreadOrigin::User,
    };
    let hooks = memory.lifecycle_hooks();
    hooks[0].on_turn_settled(&settled);
    hooks[0].on_turn_settled(&settled);
    assert_eq!(bg.call_count("collect"), 1);
    let busy = memory.runtime().busy_snapshot();
    assert_eq!(busy.pending + busy.active, 1);
    gate.release();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    assert_eq!(bg.call_count("collect"), 1);
    assert_eq!(journal_lines(&home, &bot_id).len(), 1);
    kernel.shutdown().unwrap();
}

#[test]
fn inv_mod_5_user_fork_inherits_source_driver_override_and_tool_policy() {
    // INV-MOD-5: a default User fork-of-fork inherits the source thread's
    // bound driver/model and effective ToolPolicy unless explicitly overridden.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let main = RoutingDriver::new("main");
    let driver_b = RoutingDriver::new("driver-b");
    let bg = RoutingDriver::new("bg");
    main.push_main(TestReply::Text("root-done".to_owned()));
    driver_b.push_main(TestReply::Text("fork1-done".to_owned()));
    driver_b.push_main(TestReply::Text("fork2-done".to_owned()));
    for _ in 0..2 {
        driver_b.push_collect(TestReply::Text(noop_collect_json("fork turn")));
    }
    for _ in 0..3 {
        bg.push_collect(TestReply::Text(noop_collect_json("turn")));
    }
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
    let bot_id = kernel.create_bot(None, None).unwrap();
    let root = kernel
        .create_thread(&bot_id, Some("driver-root".to_owned()), None)
        .unwrap();
    kernel
        .send(&root, make_item(&*ids, &clock, "root"))
        .unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &root, "root-done"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);

    let allowed: BTreeSet<ToolName> = BTreeSet::from([ToolName::from("memory_list")]);
    let fork1 = kernel
        .fork_thread(
            root.clone(),
            ForkOptions {
                driver: Some(Arc::clone(&driver_b) as Arc<dyn ModelDriver>),
                tool_policy: ToolPolicy::Allow(allowed.clone()),
                ..ForkOptions::default()
            },
        )
        .unwrap();
    assert_eq!(
        kernel.get_thread(&fork1).unwrap().origin,
        ThreadOrigin::User
    );
    kernel
        .send(&fork1, make_item(&*ids, &clock, "fork1"))
        .unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &fork1, "fork1-done"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);

    let fork2 = kernel
        .fork_thread(fork1.clone(), ForkOptions::default())
        .unwrap();
    assert_eq!(
        kernel.get_thread(&fork2).unwrap().origin,
        ThreadOrigin::User
    );
    assert_eq!(
        kernel
            .thread_handle(&fork2)
            .unwrap()
            .task_context()
            .tool_policy,
        ToolPolicy::Allow(allowed)
    );
    kernel
        .send(&fork2, make_item(&*ids, &clock, "fork2"))
        .unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &fork2, "fork2-done"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(main.call_count("main"), 1, "only root used main driver");
    assert_eq!(
        driver_b.call_count("main"),
        2,
        "fork1 override driver was inherited by default fork-of-fork"
    );
    kernel.shutdown().unwrap();
}

#[test]
fn inv_mod_5_user_fork_inherits_source_tool_policy_for_cache_prefix() {
    // INV-MOD-5: ordinary User forks (including fork-of-fork) inherit the
    // source thread's effective ToolPolicy so the provider tools prefix stays
    // byte-identical instead of being widened back to All.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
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
    let bot_id = kernel.create_bot(None, None).unwrap();
    let root = kernel
        .create_thread(&bot_id, Some("policy-root".to_owned()), None)
        .unwrap();
    assert_eq!(
        kernel
            .thread_handle(&root)
            .unwrap()
            .task_context()
            .tool_policy,
        ToolPolicy::All
    );
    let allowed: BTreeSet<ToolName> = BTreeSet::from([ToolName::from("memory_list")]);
    let narrow = kernel
        .fork_thread(
            root.clone(),
            ForkOptions {
                tool_policy: ToolPolicy::Allow(allowed.clone()),
                ..ForkOptions::default()
            },
        )
        .unwrap();
    assert_eq!(
        kernel
            .thread_handle(&narrow)
            .unwrap()
            .task_context()
            .tool_policy,
        ToolPolicy::Allow(allowed.clone())
    );
    let inherited = kernel
        .fork_thread(narrow.clone(), ForkOptions::default())
        .unwrap();
    assert_eq!(
        kernel.get_thread(&inherited).unwrap().origin,
        ThreadOrigin::User
    );
    assert_eq!(
        kernel
            .thread_handle(&inherited)
            .unwrap()
            .task_context()
            .tool_policy,
        ToolPolicy::Allow(allowed)
    );
    kernel.shutdown().unwrap();
}

#[test]
fn inv_mem_20_snapshot_cache_is_cleaned_on_interrupt_and_close() {
    // INV-MEM-20: frozen turn snapshot entries are removed on cancellation and
    // thread close without leaking.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let bot_id = predicted_bot(&ids);
    seed_memory_plain(
        &home.dir,
        &bot_id,
        &[("facts.md", "User likes tea\nDrinks tea daily.")],
    );
    let gate = BlockGate::new();
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    main.push_main(TestReply::Block {
        gate: Arc::clone(&gate),
        text: "late".to_owned(),
    });
    bg.push_recall(TestReply::Text(
        r#"{"relevant":[],"missing":null}"#.to_owned(),
    ));
    bg.push_collect(TestReply::Text(noop_collect_json("interrupted")));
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
    let thread = kernel
        .create_thread(&bot_id, Some("interruptible".to_owned()), None)
        .unwrap();
    kernel
        .send(&thread, make_item(&*ids, &clock, "block-me"))
        .unwrap();
    assert!(gate.wait_entered(Duration::from_secs(5)));
    assert!(wait_until(Duration::from_secs(5), || {
        memory.active_turn_snapshot_count() == 1
    }));
    kernel.interrupt(&thread, Some("stop".to_owned())).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        memory.active_turn_snapshot_count() == 0
    }));
    kernel
        .terminate_thread(&thread, Some("done".to_owned()))
        .unwrap();
    assert_eq!(memory.active_turn_snapshot_count(), 0);
    kernel.shutdown().unwrap();
}
