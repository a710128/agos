#![allow(missing_docs)]
mod common;

use agos_bot::memory::batch::{
    Batch, BatchActor, EntryDraft, EvidenceResolver, EvidenceSource, MemoryOp,
};
use agos_bot::memory::config::MemoryConfig;
use agos_bot::memory::model::{EntryOrigin, PagePath};
use agos_bot::memory::store::BotStore;
use agos_cli::Client;
use agos_domain::{
    BotId, ContentBlock, DeterministicIdGenerator, IdGenerator, SpecialKind, SpecialPayload,
};
use agos_model::{MEMORY_CONTEXT_MARKER, ModelDriver, render_special};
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
    for message in input.messages() {
        for block in &message.content {
            match block {
                ContentBlock::Text { text: content, .. } => {
                    text.push_str(content);
                    text.push('\n');
                }
                ContentBlock::Special(special) => {
                    if let Ok(rendered) = render_special(special) {
                        text.push_str(&rendered);
                        text.push('\n');
                    }
                }
                _ => {}
            }
        }
    }
    text
}

fn special_blocks(input: &agos_model::ModelInput) -> Vec<&agos_domain::SpecialBlock> {
    input
        .messages()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::Special(special) => Some(special),
            _ => None,
        })
        .collect()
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
    // Main input carries the canonical MemoryContext special block and can
    // see both world tools and memory tools.
    let blocks = special_blocks(&main_inputs[0]);
    let context = blocks
        .iter()
        .find(|block| block.kind == SpecialKind::MemoryContext)
        .expect("memory context special block");
    assert_eq!(context.marker, MEMORY_CONTEXT_MARKER);
    let SpecialPayload::MemoryContext(payload) = &context.payload else {
        panic!("expected MemoryContext payload");
    };
    let main_memory_body = payload.body.clone();
    assert!(main_memory_body.contains("F-0001"));
    assert!(main_memory_body.contains("User prefers teal"));
    assert!(!main_memory_body.contains(MEMORY_CONTEXT_MARKER));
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
    // as the source Thread; restriction is carried by one canonical ToolPermissions block.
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
        let blocks = special_blocks(input);
        let permissions = blocks
            .iter()
            .find(|block| block.kind == SpecialKind::ToolPermissions)
            .expect("internal fork ToolPermissions special block");
        let SpecialPayload::ToolPermissions(payload) = &permissions.payload else {
            panic!("expected ToolPermissions payload");
        };
        assert!(payload.message.contains(
            "allowed tools: memory_list, memory_read, memory_read_history, memory_search"
        ));
        assert!(payload.message.contains("forbidden tools: fake_echo"));
        let inherited_contexts: Vec<_> = blocks
            .iter()
            .filter_map(|block| match &block.payload {
                SpecialPayload::MemoryContext(payload)
                    if block.kind == SpecialKind::MemoryContext =>
                {
                    Some(payload.body.clone())
                }
                _ => None,
            })
            .collect();
        assert!(
            inherited_contexts.len() <= 1
                && inherited_contexts
                    .iter()
                    .all(|body| body == &main_memory_body),
            "internal fork may only inherit the source shared-prefix MemoryContext, never a new proposal"
        );
    }
    assert!(saw_recall && saw_collect);
    // MemoryContext is a single canonical special block with a bare body and
    // no outer marker in canonical payload; it is never plain user text.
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
    let canonical_context: Vec<_> = snapshot
        .messages
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::Special(special) if special.kind == SpecialKind::MemoryContext => {
                Some(special)
            }
            _ => None,
        })
        .collect();
    assert_eq!(canonical_context.len(), 1);
    let SpecialPayload::MemoryContext(payload) = &canonical_context[0].payload else {
        panic!("expected canonical MemoryContext payload");
    };
    assert!(payload.body.contains("F-0001"));
    assert!(!payload.body.contains(MEMORY_CONTEXT_MARKER));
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
    let blocks2 = special_blocks(&inputs2[0]);
    let context2 = blocks2
        .iter()
        .find(|block| block.kind == SpecialKind::MemoryContext)
        .expect("restarted memory context");
    let SpecialPayload::MemoryContext(payload2) = &context2.payload else {
        panic!("expected MemoryContext payload");
    };
    assert!(
        payload2.body.contains("User likes green"),
        "context: {}",
        payload2.body
    );
    assert!(payload2.body.contains("F-0002"));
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
