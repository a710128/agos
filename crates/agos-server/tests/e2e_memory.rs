#![allow(missing_docs)]
mod common;

use agos_bot::memory::batch::{
    Batch, BatchActor, EntryDraft, EvidenceResolver, EvidenceSource, MemoryOp,
};
use agos_bot::memory::config::MemoryConfig;
use agos_bot::memory::model::{EntryOrigin, PagePath};
use agos_bot::memory::store::BotStore;
use agos_cli::Client;
use agos_domain::{BotId, DeterministicIdGenerator, IdGenerator};
use agos_model::{MEMORY_CONTEXT_MARKER, ModelDriver};
use agos_protocol::ThreadGetParams;
use agos_server::ServerBuilder;
use agos_server::config::ServerConfig;
use agos_testkit::{TestHome, wait_until};
use agos_tools::fakes::register_fake_echo;
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{
    FnDriver, TIMEOUT, create_bot, create_thread, response_text, send_user, wait_thread_text,
};

struct AcceptAll;

impl EvidenceResolver for AcceptAll {
    fn resolve(&self, _bot_id: &BotId, _evidence: &str) -> EvidenceSource {
        EvidenceSource::UserOrClient
    }
}

fn seed_memory_plain(home: &Path, bot_id: &BotId, pages: &[(&str, &str)]) {
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let evidence = ids.next_message_id().to_string();
    let mut store = BotStore::open(home, bot_id, Arc::new(AcceptAll)).expect("open seed store");
    let mut ops = Vec::new();
    for (page, body) in pages {
        ops.push(MemoryOp::AddEntry {
            target: PagePath::parse(page).expect("page path"),
            draft: EntryDraft::new(
                "2027-01-01",
                EntryOrigin::Collect,
                vec![evidence.clone()],
                *body,
            ),
        });
    }
    store
        .commit(Batch::new(BatchActor::Collector).with_ops(ops))
        .expect("seed commit");
}

fn memory_root(home: &TestHome, bot_id: &BotId) -> PathBuf {
    agos_bot::memory::store::memory_root_for(home.path(), bot_id)
}

fn journal_lines(home: &TestHome, bot_id: &BotId) -> usize {
    let root = memory_root(home, bot_id);
    let mut count = 0usize;
    let _ = agos_bot::memory::journal::visit_journal(&root, None, None, |_line| {
        count += 1;
        true
    });
    count
}

fn input_text(input: &agos_model::ModelInput) -> String {
    let mut text = String::new();
    for block in input.tail_blocks() {
        text.push_str(&block.content);
        text.push('\n');
    }
    for message in input.messages() {
        for block in &message.content {
            text.push_str(block.text_content().unwrap_or(""));
            text.push('\n');
        }
    }
    text
}

#[test]
fn inv_mem_15_inv_mem_18_inv_ker_3_memory_coexists_with_tools_and_loop_survives_restart() {
    let home = TestHome::new();
    let ids = Arc::new(DeterministicIdGenerator::new(1_700_000_000_000));
    let predicted_bot = {
        let clone = (*ids).clone();
        clone.next_bot_id()
    };
    seed_memory_plain(
        home.path(),
        &predicted_bot,
        &[("facts.md", "User prefers teal\nFavorite color is teal.")],
    );
    let user_message: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let bg_message = Arc::clone(&user_message);
    let main = FnDriver::new("main", move |input, _index| {
        let text = input_text(input);
        if text.contains("<agos_memory_collect>") {
            let evidence = bg_message
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
                .unwrap_or_else(|| "msg_018f0000-0000-7000-8000-000000000000".to_owned());
            let output = json!({
                "summary": "user likes green",
                "writes": [{
                    "op": "add",
                    "kind": "facts",
                    "body": "User likes green\nFavorite color is green.",
                    "evidence": [evidence],
                }],
                "layout": null,
            });
            response_text(&[&output.to_string()])
        } else if text.contains("<agos_memory_recall>") {
            response_text(&[
                &json!({"relevant":[{"ref":"F-0001","why":"color preference"}],"missing":null})
                    .to_string(),
            ])
        } else {
            response_text(&["answer-one"])
        }
    });
    let mut config = ServerConfig::for_home(home.path());
    // Keep the tidy window outside the current wall-clock hour so this
    // real-clock e2e test does not flake during the default 03:00-08:00 UTC window.
    let utc_minutes = (std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        / 60
        % 1440) as i32;
    let mut offset = 720 - utc_minutes;
    if offset < -720 {
        offset += 1440;
    }
    let memory_settings = agos_server::config::MemorySettings {
        enabled: true,
        config: MemoryConfig {
            tidy_timezone_offset_minutes: offset,
            ..Default::default()
        },
    };
    config.memory = memory_settings.clone();
    let server = ServerBuilder::new(config)
        .main_driver(main.clone() as Arc<dyn ModelDriver>)
        .background_driver(main.clone() as Arc<dyn ModelDriver>)
        .ids(ids.clone() as Arc<dyn IdGenerator>)
        .configure_tools(|runtime| {
            assert!(register_fake_echo(runtime));
        })
        .start()
        .expect("start memory server");
    let client = Client::connect(server.socket_path()).expect("connect");
    let bot = create_bot(&client, Some("mem-bot"), None);
    assert_eq!(
        bot.bot_id, predicted_bot,
        "deterministic id generator prediction"
    );
    let thread = create_thread(&client, &bot.bot_id, Some("memory-thread"));
    let msg_id = send_user(&client, &thread.thread_id, "please remember I like green");
    *user_message
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(msg_id.as_str().to_owned());
    assert!(wait_thread_text(&client, &thread.thread_id, "answer-one"));
    let facts_path = memory_root(&home, &bot.bot_id).join("facts.md");
    let collected = wait_until(Duration::from_secs(10), || {
        journal_lines(&home, &bot.bot_id) >= 1
            && std::fs::read_to_string(&facts_path)
                .map(|text| text.contains("User likes green"))
                .unwrap_or(false)
    });
    assert!(
        collected,
        "collector did not commit journal/entry; diagnostics: {:?}",
        server.memory_diagnostics()
    );
    assert_eq!(
        server
            .kernel()
            .wait_for_extension_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    );

    // Source and forks share one driver (forks inherit source driver/model).
    let all_inputs = main.inputs();
    let main_inputs: Vec<_> = all_inputs
        .iter()
        .filter(|input| {
            let text = input_text(input);
            !text.contains("<agos_memory_recall>") && !text.contains("<agos_memory_collect>")
        })
        .cloned()
        .collect();
    assert_eq!(main_inputs.len(), 1);
    // Main input got the memory context as the last TailBlock and can see both tools and memory tools.
    let blocks = main_inputs[0].tail_blocks();
    let last = blocks.last().expect("memory context tail block");
    assert_eq!(last.marker.as_str(), MEMORY_CONTEXT_MARKER);
    assert!(last.content.contains("F-0001"));
    assert!(last.content.contains("User prefers teal"));
    let main_tools: Vec<String> = main_inputs[0].tool_names();
    assert!(main_tools.iter().any(|name| name == "fake_echo"));
    for name in [
        "memory_list",
        "memory_read",
        "memory_search",
        "memory_read_history",
    ] {
        assert!(
            main_tools.iter().any(|tool| tool == name),
            "main tools missing {name}"
        );
    }

    // Internal recall/collector forks inherit the exact same visible tool list
    // as the source Thread; restriction is expressed in a tail note.
    let bg_inputs: Vec<_> = all_inputs
        .iter()
        .filter(|input| {
            let text = input_text(input);
            text.contains("<agos_memory_recall>") || text.contains("<agos_memory_collect>")
        })
        .cloned()
        .collect();
    assert!(bg_inputs.len() >= 2);
    let mut saw_recall = false;
    let mut saw_collect = false;
    let mut main_tools_sorted = main_tools.clone();
    main_tools_sorted.sort();
    for input in &bg_inputs {
        let text = input_text(input);
        saw_recall |= text.contains("<agos_memory_recall>");
        saw_collect |= text.contains("<agos_memory_collect>");
        let mut tools = input.tool_names();
        tools.sort();
        assert_eq!(
            tools, main_tools_sorted,
            "internal forks inherit the source visible tool list"
        );
        let note = input
            .tail_blocks()
            .iter()
            .find(|block| block.marker.as_str() == agos_thread::TOOL_PERMISSION_MARKER)
            .expect("internal fork tail permission note");
        assert!(note.content.contains(
            "allowed tools: memory_list, memory_read, memory_read_history, memory_search"
        ));
        assert!(note.content.contains("forbidden tools: fake_echo"));
        assert!(
            input
                .tail_blocks()
                .iter()
                .all(|block| block.marker.as_str() != MEMORY_CONTEXT_MARKER)
        );
    }
    assert!(saw_recall && saw_collect);
    // Memory context marker is never written to canonical history.
    let snapshot = client
        .thread_get(
            &ThreadGetParams {
                thread_id: thread.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert!(snapshot.messages.iter().all(|message| {
        message.content.iter().all(|block| {
            block
                .text_content()
                .is_none_or(|text| !text.contains(MEMORY_CONTEXT_MARKER))
        })
    }));
    server.shutdown().unwrap();
    drop(client);

    // Restart on the same home with real memory; recall reads the collector entry back.
    let main2 = FnDriver::new("main2", move |input, _index| {
        let text = input_text(input);
        if text.contains("<agos_memory_collect>") {
            response_text(&[&json!({"summary":"noop","writes":[],"layout":null}).to_string()])
        } else if text.contains("<agos_memory_recall>") {
            response_text(&[
                &json!({"relevant":[{"ref":"F-0002","why":"liked color memory"}],"missing":null})
                    .to_string(),
            ])
        } else {
            response_text(&["answer-two"])
        }
    });
    let mut config2 = ServerConfig::for_home(home.path());
    config2.memory = memory_settings;
    let server2 = ServerBuilder::new(config2)
        .main_driver(main2.clone() as Arc<dyn ModelDriver>)
        .background_driver(main2.clone() as Arc<dyn ModelDriver>)
        .configure_tools(|runtime| {
            assert!(register_fake_echo(runtime));
        })
        .start()
        .expect("restart memory server");
    let client2 = Client::connect(server2.socket_path()).expect("connect");
    let thread2 = create_thread(&client2, &bot.bot_id, Some("memory-thread-2"));
    send_user(&client2, &thread2.thread_id, "what is my favorite color?");
    assert!(wait_thread_text(&client2, &thread2.thread_id, "answer-two"));
    let inputs2: Vec<_> = main2
        .inputs()
        .into_iter()
        .filter(|input| {
            let text = input_text(input);
            !text.contains("<agos_memory_recall>") && !text.contains("<agos_memory_collect>")
        })
        .collect();
    assert_eq!(inputs2.len(), 1);
    let context2 = inputs2[0]
        .tail_blocks()
        .iter()
        .find(|block| block.marker.as_str() == MEMORY_CONTEXT_MARKER)
        .expect("restarted memory context");
    assert!(
        context2.content.contains("User likes green"),
        "context: {}",
        context2.content
    );
    assert!(context2.content.contains("F-0002"));
    let idle = agos_testkit::wait_until(Duration::from_secs(5), || {
        matches!(
            server2
                .kernel()
                .wait_for_extension_idle(Duration::from_millis(50)),
            agos_thread::IdleStatus::Idle
        )
    });
    assert!(idle);
    server2.shutdown().unwrap();
    drop(client2);
    // Reopen the memory store after shutdown to verify no pending manifest leaked.
    let store = BotStore::open(home.path(), &bot.bot_id, Arc::new(AcceptAll)).expect("open memory");
    assert!(store.state().pending.is_empty());
    assert!(journal_lines(&home, &bot.bot_id) >= 2);
}
