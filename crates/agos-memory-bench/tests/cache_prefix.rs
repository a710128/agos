//! Prompt-cache prefix invariance tests for User forks against their source thread.
//!
//! Spec: docs/architecture/models.md, docs/architecture/threads.md

use agos_bot::MemorySubsystem;
use agos_bot::memory::batch::{
    Batch, BatchActor, EntryDraft, EvidenceResolver, EvidenceSource, MemoryOp,
};
use agos_bot::memory::config::MemoryConfig;
use agos_bot::memory::model::{EntryOrigin, PagePath};
use agos_bot::memory::store::BotStore;
use agos_domain::*;
use agos_kernel::{Kernel, KernelPorts, RuntimeHostConfig, ThreadVisibility};
use agos_model::*;
use agos_model_rig::{CacheDiffLayer, RigProvider, match_cache_prefix, provider_cache_prefix};
use agos_plugin::{
    BotPlugin, Capability, PluginError, PluginFactory, PluginManifest, PluginOpenCtx,
    PluginOpenError, PluginRegistry,
};
use agos_runtime_host::{HostClock, ManualClock};
use agos_storage::{Storage, StorageOptions};
use agos_thread::{ForkOptions, HintSpec, HistorySource, IdleStatus, ToolExecution, ToolSpec};
use agos_tools::{ToolRuntime, ToolsPluginFactory};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const START_MS: u64 = 1_700_000_000_000;
const MODEL: &str = "deepseek-v4.1-flash-mb";
static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempHome {
    dir: std::path::PathBuf,
}

impl TempHome {
    fn new() -> Self {
        let id = TEMP_COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "agos-cache-prefix-test-{}-{}",
            std::process::id(),
            id
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp home");
        Self { dir }
    }

    fn db_path(&self) -> std::path::PathBuf {
        self.dir.join("agos.db")
    }
}

impl Drop for TempHome {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct AcceptAll;
impl EvidenceResolver for AcceptAll {
    fn resolve(&self, _bot_id: &BotId, _evidence: &str) -> EvidenceSource {
        EvidenceSource::UserOrClient
    }
}

fn seed_memory(home: &Path, bot_id: &BotId) {
    let ids = DeterministicIdGenerator::new(START_MS);
    let evidence = ids.next_message_id().to_string();
    let mut store = BotStore::open(home, bot_id, Arc::new(AcceptAll)).expect("open seed store");
    store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("facts.md").expect("page"),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![evidence],
                    "User likes tea\nDrinks tea daily.",
                ),
            }]),
        )
        .expect("seed commit");
}

fn assemble_with_plugins(
    ports: KernelPorts,
    home: &TempHome,
    factories: Vec<Arc<dyn PluginFactory>>,
) -> Kernel {
    let defaults: Vec<BotPluginRegistration> = factories
        .iter()
        .map(|factory| {
            let manifest = factory.manifest();
            BotPluginRegistration::new(
                manifest.id.clone(),
                manifest.version,
                JsonValue::Object(Default::default()),
            )
        })
        .collect();
    let registry = PluginRegistry::try_from_factories(factories).expect("plugin registry");
    let ports = ports
        .with_plugin_data_root(home.dir.clone())
        .with_default_plugins(defaults);
    Kernel::assemble(ports, registry).expect("assemble")
}

fn generic_tools_runtime() -> Arc<ToolRuntime> {
    let mut runtime = ToolRuntime::new();
    assert!(
        runtime.register(
            ToolSpec::new(
                "generic_alpha",
                serde_json::from_value(serde_json::json!({
                    "type": "object",
                    "properties": {"q": {"type": "string"}}
                }))
                .expect("json"),
            )
            .with_description("Generic alpha tool"),
            Arc::new(|_, _| Ok(ToolExecution::ok("generic tool result"))),
        )
    );
    assert!(
        runtime.register(
            ToolSpec::new(
                "generic_beta",
                serde_json::from_value(serde_json::json!({
                    "type": "object",
                    "properties": {}
                }))
                .expect("json"),
            )
            .with_description("Generic beta tool"),
            Arc::new(|_, _| Ok(ToolExecution::ok("generic tool result"))),
        )
    );
    Arc::new(runtime)
}

#[derive(Clone)]
enum Reply {
    Text(String),
    ToolCalls(Vec<(String, String)>),
    Error(ModelError),
}

struct ScriptDriver {
    replies: Mutex<BTreeMap<String, VecDeque<Reply>>>,
    calls: Mutex<Vec<(String, ModelInput)>>,
}

impl ScriptDriver {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(BTreeMap::new()),
            calls: Mutex::new(Vec::new()),
        })
    }

    fn push(&self, role: &str, reply: Reply) {
        self.replies
            .lock()
            .expect("replies")
            .entry(role.to_owned())
            .or_default()
            .push_back(reply);
    }

    fn call_count(&self, role: &str) -> usize {
        self.calls
            .lock()
            .expect("calls")
            .iter()
            .filter(|(r, _)| r == role)
            .count()
    }

    fn inputs(&self, role: &str) -> Vec<ModelInput> {
        self.calls
            .lock()
            .expect("calls")
            .iter()
            .filter(|(r, _)| r == role)
            .map(|(_, input)| input.clone())
            .collect()
    }

    fn classify(input: &ModelInput) -> String {
        let rendered = serde_json::to_string(&input.normalized_json()).unwrap_or_default();
        if rendered.contains("<agos_memory_collect>") {
            "collect".to_owned()
        } else if rendered.contains("<agos_memory_recall>") {
            "recall".to_owned()
        } else if rendered.contains("<agos_memory_tidy>") {
            "tidy".to_owned()
        } else {
            "main".to_owned()
        }
    }
}

struct ScriptStream {
    events: VecDeque<ModelEvent>,
}

impl ModelStream for ScriptStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        self.events.pop_front()
    }
}

impl ModelDriver for ScriptDriver {
    fn driver_name(&self) -> &str {
        "scripted-cache"
    }

    fn model_name(&self) -> &str {
        MODEL
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let role = Self::classify(&input);
        let reply = self
            .replies
            .lock()
            .expect("replies")
            .get_mut(&role)
            .and_then(|queue| queue.pop_front())
            .ok_or_else(|| ModelError::driver(format!("no scripted reply for role {role}")))?;
        self.calls
            .lock()
            .expect("calls")
            .push((role, input.clone()));
        let mut events = VecDeque::new();
        match reply {
            Reply::Text(text) => {
                events.push_back(ModelEvent::TextDelta { delta: text });
                events.push_back(ModelEvent::Completed {
                    finish_reason: FinishReason::Stop,
                    usage: None,
                });
            }
            Reply::ToolCalls(calls) => {
                for (index, (name, args)) in calls.into_iter().enumerate() {
                    events.push_back(ModelEvent::ToolCallDelta(
                        ToolCallDelta::new(index as u32, args)
                            .with_call_id(format!("provider-{index}"))
                            .with_name(name),
                    ));
                }
                events.push_back(ModelEvent::Completed {
                    finish_reason: FinishReason::ToolCalls,
                    usage: None,
                });
            }
            Reply::Error(error) => events.push_back(ModelEvent::Error(error)),
        }
        Ok(Box::new(ScriptStream { events }))
    }
}

fn make_item(ids: &DeterministicIdGenerator, clock: &ManualClock, text: &str) -> InboxItem {
    let id = ids.next_message_id();
    InboxItem::new(
        id.clone(),
        ItemType::User,
        Delivery::Steer,
        true,
        MessageSource::Client {
            client_id: "test".to_owned(),
        },
        vec![ContentBlock::text(
            text,
            Provenance::Client {
                client_id: "test".to_owned(),
            },
        )],
        format!("dedup-{}", id.as_str()),
        Timestamp::from_unix_millis(clock.now_ms()),
    )
}

fn wait_until<F: FnMut() -> bool>(timeout: Duration, mut predicate: F) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if predicate() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn wait_final_text(kernel: &Kernel, bot_id: &BotId, thread_id: &ThreadId, expected: &str) -> bool {
    wait_until(Duration::from_secs(5), || {
        let Ok(snapshot) = kernel.thread_history(bot_id, thread_id, HistoryQuery::default()) else {
            return false;
        };
        snapshot.page.messages.iter().rev().any(|message| {
            matches!(message.source, MessageSource::Model)
                && message
                    .content
                    .iter()
                    .filter_map(|block| block.text_content())
                    .collect::<String>()
                    .contains(expected)
        })
    })
}

fn wait_idle(kernel: &Kernel) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let status = kernel.wait_for_extension_idle(Duration::from_millis(20));
        if matches!(status, IdleStatus::Idle | IdleStatus::ParkedRemain { .. }) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "extension did not become idle: {status:?}"
        );
    }
}

fn add_fact_json(event_id: &MessageId, summary: &str, body: &str) -> String {
    serde_json::json!({
        "summary": summary,
        "writes": [{
            "op": "add",
            "kind": "facts",
            "body": format!("{summary}\n{body}"),
            "evidence": [event_id.as_str()],
        }],
        "layout": null,
    })
    .to_string()
}

fn text_of(input: &ModelInput) -> String {
    let mut out = Vec::new();
    for message in input.messages() {
        for block in &message.content {
            if let Some(text) = block.text_content() {
                out.push(text.to_owned());
            }
            if let ContentBlock::Special(special) = block
                && let Ok(rendered) = render_special(special)
            {
                out.push(rendered);
            }
        }
    }
    out.join("\n")
}

fn special_blocks_of(input: &ModelInput) -> Vec<&SpecialBlock> {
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

fn memory_context_bodies_of(input: &ModelInput) -> Vec<String> {
    special_blocks_of(input)
        .into_iter()
        .filter_map(|special| match &special.payload {
            SpecialPayload::MemoryContext(payload) => Some(payload.body.clone()),
            _ => None,
        })
        .collect()
}

fn latest_memory_context_of(input: &ModelInput) -> Option<String> {
    memory_context_bodies_of(input).into_iter().last()
}

fn tool_permission_notes(input: &ModelInput) -> Vec<String> {
    special_blocks_of(input)
        .into_iter()
        .filter_map(|special| match &special.payload {
            SpecialPayload::ToolPermissions(payload) => Some(payload.message.clone()),
            _ => None,
        })
        .collect()
}

fn provider_prefix(input: &ModelInput) -> agos_model_rig::ProviderCachePrefix {
    provider_cache_prefix(RigProvider::OpenAiCompatible, MODEL, input).expect("provider prefix")
}

fn assert_full_shared_prefix_invariant(
    source: &ModelInput,
    fork: &ModelInput,
    shared_messages: usize,
    expected_system_snippet: &str,
) -> agos_model_rig::ProviderCachePrefix {
    let source_prefix = provider_prefix(source);
    let fork_prefix = provider_prefix(fork);

    assert_eq!(
        source_prefix.system, fork_prefix.system,
        "system prompt bytes must be identical between User source and fork"
    );
    assert!(
        String::from_utf8_lossy(&source_prefix.system).contains(expected_system_snippet),
        "system prompt must include {expected_system_snippet}"
    );
    assert_eq!(
        source_prefix.tools, fork_prefix.tools,
        "tools bytes (order/schema/description) must be identical between source and fork"
    );
    assert!(!source_prefix.tools.is_empty());
    assert_eq!(
        source_prefix.messages[..shared_messages],
        fork_prefix.messages[..shared_messages],
        "shared history prefix messages must be byte-identical"
    );

    // The shared prefix slice (system + tools + shared history) must match 100%.
    let source_shared = source_prefix.with_message_prefix(shared_messages);
    let fork_shared = fork_prefix.with_message_prefix(shared_messages);
    assert_eq!(source_shared.system, fork_shared.system);
    assert_eq!(source_shared.tools, fork_shared.tools);
    assert_eq!(source_shared.messages, fork_shared.messages);
    let shared_match = match_cache_prefix(&source_shared, &fork_shared);
    assert_eq!(shared_match.first_diff_layer, CacheDiffLayer::None);
    assert_eq!(shared_match.first_diff_segment, None);
    assert_eq!(
        shared_match.matched_prefix_segments,
        2 + shared_messages as u64
    );
    assert_eq!(
        shared_match.matched_prefix_bytes,
        shared_match.total_prefix_bytes
    );
    assert_eq!(shared_match.cache_hit_ratio, 1.0);

    // Full request LCP covers system + tools + shared history, then diverges after it.
    let full_match = match_cache_prefix(&source_prefix, &fork_prefix);
    assert_eq!(full_match.first_diff_layer, CacheDiffLayer::Messages);
    assert_eq!(full_match.first_diff_segment, Some(shared_messages as u64));
    assert_eq!(
        full_match.matched_prefix_segments,
        2 + shared_messages as u64
    );
    assert_eq!(full_match.matched_prefix_bytes, source_shared.total_bytes());
    assert_eq!(full_match.matched_prefix_chars, source_shared.total_chars());
    assert_eq!(
        full_match.matched_prefix_tokens_est,
        source_shared.total_chars().div_ceil(4)
    );
    assert_eq!(full_match.total_prefix_bytes, fork_prefix.total_bytes());
    assert_eq!(
        full_match.cache_hit_ratio,
        full_match.matched_prefix_bytes as f64 / full_match.total_prefix_bytes as f64
    );
    fork_shared
}

struct GenericStaticPlugin {
    manifest: PluginManifest,
}

struct GenericStaticFactory;

impl PluginFactory for GenericStaticFactory {
    fn manifest(&self) -> PluginManifest {
        PluginManifest::new(
            PluginId::new("generic-static").expect("id"),
            PluginVersion::new(1, 0, 0),
            BTreeSet::from([Capability::SystemPrompt]),
            BTreeSet::new(),
        )
    }

    fn validate_config(&self, config: &JsonValue) -> Result<(), PluginError> {
        agos_domain::validate_plugin_config(config).map_err(PluginError::invalid_config)
    }

    fn open(&self, _ctx: PluginOpenCtx) -> Result<Arc<dyn BotPlugin>, PluginOpenError> {
        Ok(Arc::new(GenericStaticPlugin {
            manifest: self.manifest(),
        }))
    }
}

impl BotPlugin for GenericStaticPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    fn system_sections(&self) -> Vec<SystemSection> {
        vec![SystemSection::new(
            Provenance::System,
            "<generic_static>",
            "generic static rules",
        )]
    }

    fn on_thread_lifecycle(
        &self,
        _ctx: &agos_plugin::ThreadLifecycleCtx,
        _reg: &mut dyn agos_plugin::ThreadHookRegistrar,
    ) -> Result<(), PluginError> {
        Ok(())
    }

    fn on_thread_hook(&self, _ctx: &agos_plugin::ThreadHookCtx<'_>) -> agos_plugin::HookOutcome {
        agos_plugin::HookOutcome::Empty
    }

    fn startup(&self, _ctx: &agos_plugin::BotStartupCtx) -> Result<(), PluginError> {
        Ok(())
    }

    fn on_bot_deleted(&self, _ctx: &agos_plugin::BotDeleteCtx) {}

    fn shutdown(&self, _ctx: &agos_plugin::ShutdownCtx) -> Result<(), PluginError> {
        Ok(())
    }
}

#[test]
fn generic_user_fork_inherits_static_system_tools_and_history_prefix_inv_mod_5() {
    // INV-MOD-5 / INV-THR-9: independently of memory, a default User fork and
    // fork-of-fork inherit static system contributions, tools/order/schema,
    // shared history prefix, and (via ForkOptions defaults) driver/model
    // options; fork hints/new messages stay after the shared prefix.
    let home = TempHome::new();
    let clock = Arc::new(ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let driver = ScriptDriver::new();
    let fork_driver = ScriptDriver::new();
    let storage = Storage::open_with_options(
        home.db_path(),
        StorageOptions {
            queue_capacity: 4096,
            manual_writer: false,
        },
    )
    .expect("storage");
    let clock_trait: Arc<dyn HostClock> = Arc::clone(&clock) as Arc<dyn HostClock>;
    let ids_trait: Arc<dyn IdGenerator> = Arc::clone(&ids) as Arc<dyn IdGenerator>;
    let ports = KernelPorts::new(
        storage,
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
        clock_trait,
        ids_trait,
        RuntimeHostConfig::default(),
    )
    .with_background_driver(Some(Arc::clone(&driver) as Arc<dyn ModelDriver>))
    .expect("background driver");
    let factories: Vec<Arc<dyn PluginFactory>> = vec![
        ToolsPluginFactory::shared(generic_tools_runtime()),
        Arc::new(GenericStaticFactory),
    ];
    let kernel = assemble_with_plugins(ports, &home, factories);
    let bot_id = kernel.create_bot(None, None).expect("bot");

    let source_one = make_item(&ids, &clock, "generic source one");
    let source_two = make_item(&ids, &clock, "generic source two");
    let fork_one = make_item(&ids, &clock, "generic fork one");
    let fork_two = make_item(&ids, &clock, "generic fork follow");
    let fork2_one = make_item(&ids, &clock, "generic fork2 one");
    driver.push(
        "main",
        Reply::ToolCalls(vec![(
            "generic_alpha".to_owned(),
            "{\"q\":\"x\"}".to_owned(),
        )]),
    );
    driver.push("main", Reply::Text("generic answer one".to_owned()));
    driver.push("main", Reply::Text("generic answer two".to_owned()));
    // Separate driver instance with the same provider/model is still cache-compatible.
    fork_driver.push("main", Reply::Text("generic fork answer".to_owned()));
    fork_driver.push("main", Reply::Text("generic fork follow answer".to_owned()));
    fork_driver.push("main", Reply::Text("generic fork2 answer".to_owned()));

    let source = kernel
        .create_thread(&bot_id, Some("generic-source".to_owned()), None)
        .unwrap();
    kernel.send(&source, source_one).unwrap();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &source,
        "generic answer one"
    ));
    wait_idle(&kernel);
    let fork1 = kernel
        .fork_thread(
            source.clone(),
            ForkOptions {
                driver: Some(Arc::clone(&fork_driver) as Arc<dyn ModelDriver>),
                hint: Some(HintSpec::new("fork hint text")),
                ..ForkOptions::default()
            },
        )
        .unwrap();
    kernel.send(&source, source_two).unwrap();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &source,
        "generic answer two"
    ));
    wait_idle(&kernel);
    kernel.send(&fork1, fork_one).unwrap();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &fork1,
        "generic fork answer"
    ));
    wait_idle(&kernel);
    let fork2 = kernel
        .fork_thread(fork1.clone(), ForkOptions::default())
        .unwrap();
    kernel.send(&fork1, fork_two).unwrap();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &fork1,
        "generic fork follow answer"
    ));
    wait_idle(&kernel);
    kernel.send(&fork2, fork2_one).unwrap();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &fork2,
        "generic fork2 answer"
    ));
    wait_idle(&kernel);

    let inputs = driver.inputs("main");
    let fork_inputs = fork_driver.inputs("main");
    assert_eq!(inputs.len(), 3);
    assert_eq!(fork_inputs.len(), 3);
    assert_eq!(
        driver.call_count("main"),
        3,
        "source used the original driver instance"
    );
    assert_eq!(
        fork_driver.call_count("main"),
        3,
        "fork1 override driver was inherited by default fork-of-fork"
    );
    assert!(text_of(&inputs[0]).contains("generic source one"));
    assert!(text_of(&inputs[1]).contains("generic source one"));
    assert!(text_of(&inputs[2]).contains("generic source two"));
    assert!(text_of(&fork_inputs[0]).contains("generic fork one"));
    assert!(text_of(&fork_inputs[1]).contains("generic fork follow"));
    assert!(text_of(&fork_inputs[2]).contains("generic fork2 one"));

    for input in &inputs {
        assert_eq!(
            input.tool_names(),
            vec!["generic_alpha".to_owned(), "generic_beta".to_owned()],
            "generic tools and order must stay stable across source/forks"
        );
        assert_eq!(input.system_sections().len(), 1);
        assert_eq!(
            input.system_sections()[0].marker.as_str(),
            "<generic_static>"
        );
        assert_eq!(input.system_sections()[0].content, "generic static rules");
    }
    for input in &fork_inputs {
        assert_eq!(
            input.tool_names(),
            vec!["generic_alpha".to_owned(), "generic_beta".to_owned()],
            "fork inherits the same tools instance/model-independent tools layer"
        );
        assert_eq!(input.system_sections(), inputs[0].system_sections());
    }

    // Tool continuation keeps system/tools and the shared message prefix;
    // canonical special blocks live in history at their append positions.
    let first = provider_prefix(&inputs[0]);
    let continuation = provider_prefix(&inputs[1]);
    assert_eq!(first.system, continuation.system);
    assert_eq!(first.tools, continuation.tools);
    assert_eq!(first.messages[0], continuation.messages[0]);
    let tool_match = match_cache_prefix(&first, &continuation);
    assert_eq!(tool_match.first_diff_layer, CacheDiffLayer::Messages);
    assert_eq!(tool_match.first_diff_segment, Some(1));
    assert_eq!(tool_match.matched_prefix_segments, 3);

    // Source follow-up vs fork first request (independent driver instance with
    // the same provider/model/options): shared source history is 4 messages.
    let source_follow = &inputs[2];
    let fork_first = &fork_inputs[0];
    assert_eq!(source_follow.tool_names(), fork_first.tool_names());
    assert_eq!(
        source_follow.system_sections(),
        fork_first.system_sections()
    );
    assert!(matches!(
        fork_first.messages()[4].content.as_slice(),
        [ContentBlock::Special(special)]
            if special.kind == SpecialKind::ForkHint
                && matches!(
                    &special.payload,
                    SpecialPayload::ForkHint(payload)
                        if payload.title.as_deref() == Some("fork hint text")
                )
    ));
    let shared4 =
        assert_full_shared_prefix_invariant(source_follow, fork_first, 4, "<generic_static>");

    // Fork hint is appended after the shared prefix; it never alters system/tools/shared history.
    let fork_first_prefix = provider_prefix(fork_first);
    assert!(text_of(fork_first).contains("fork hint text"));
    assert_eq!(
        fork_first_prefix.system,
        provider_prefix(source_follow).system
    );
    assert_eq!(
        fork_first_prefix.tools,
        provider_prefix(source_follow).tools
    );
    assert_eq!(fork_first_prefix.messages[..4], shared4.messages);

    // Fork follow-up vs fork-of-fork first request: shared fork1 history is 7 messages
    // (source shared 4 + hint + fork trigger + fork answer).
    let fork_follow = &fork_inputs[1];
    let fork2_first = &fork_inputs[2];
    assert_eq!(fork_follow.messages().len(), 8);
    let shared7 =
        assert_full_shared_prefix_invariant(fork_follow, fork2_first, 7, "<generic_static>");
    assert!(shared7.total_bytes() > shared4.total_bytes());
    assert_eq!(
        provider_prefix(fork_follow).with_message_prefix(4).messages,
        shared4.messages
    );

    kernel.shutdown().unwrap();
}

#[test]
fn default_user_fork_inherits_restricted_source_tool_policy_with_full_prefix_hit_inv_mod_5() {
    // INV-MOD-5: when the source thread has a restricted effective ToolPolicy,
    // a default User fork inherits it (does not widen to All) and keeps a
    // byte-identical system/tools/shared-history prefix (ratio 1.0).
    let home = TempHome::new();
    let clock = Arc::new(ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let driver = ScriptDriver::new();
    let storage = Storage::open_with_options(
        home.db_path(),
        StorageOptions {
            queue_capacity: 4096,
            manual_writer: false,
        },
    )
    .expect("storage");
    let clock_trait: Arc<dyn HostClock> = Arc::clone(&clock) as Arc<dyn HostClock>;
    let ids_trait: Arc<dyn IdGenerator> = Arc::clone(&ids) as Arc<dyn IdGenerator>;
    let ports = KernelPorts::new(
        storage,
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
        clock_trait,
        ids_trait,
        RuntimeHostConfig::default(),
    )
    .with_background_driver(Some(Arc::clone(&driver) as Arc<dyn ModelDriver>))
    .expect("background driver");
    let factories: Vec<Arc<dyn PluginFactory>> = vec![
        ToolsPluginFactory::shared(generic_tools_runtime()),
        Arc::new(GenericStaticFactory),
    ];
    let kernel = assemble_with_plugins(ports, &home, factories);
    let bot_id = kernel.create_bot(None, None).expect("bot");
    driver.push("main", Reply::Text("policy source answer".to_owned()));
    driver.push("main", Reply::Text("restricted follow answer".to_owned()));
    driver.push("main", Reply::Text("inherited answer".to_owned()));

    let source = kernel
        .create_thread(&bot_id, Some("policy-source".to_owned()), None)
        .unwrap();
    kernel
        .send(&source, make_item(&ids, &clock, "policy source one"))
        .unwrap();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &source,
        "policy source answer"
    ));
    wait_idle(&kernel);

    let allowed: std::collections::BTreeSet<agos_thread::ToolName> =
        std::collections::BTreeSet::from([agos_thread::ToolName::from("generic_alpha")]);
    let restricted = kernel
        .fork_thread(
            source.clone(),
            ForkOptions {
                tool_policy: agos_thread::ToolPolicy::Allow(allowed),
                ..ForkOptions::default()
            },
        )
        .unwrap();
    let inherited = kernel
        .fork_thread(restricted.clone(), ForkOptions::default())
        .unwrap();
    assert_eq!(
        kernel
            .thread_handle(&inherited)
            .unwrap()
            .task_context()
            .tool_policy,
        agos_thread::ToolPolicy::Allow(std::collections::BTreeSet::from([
            agos_thread::ToolName::from("generic_alpha")
        ]))
    );
    kernel
        .send(&restricted, make_item(&ids, &clock, "restricted follow"))
        .unwrap();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &restricted,
        "restricted follow answer"
    ));
    wait_idle(&kernel);
    kernel
        .send(&inherited, make_item(&ids, &clock, "inherited first"))
        .unwrap();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &inherited,
        "inherited answer"
    ));
    wait_idle(&kernel);

    let inputs = driver.inputs("main");
    assert_eq!(inputs.len(), 3);
    // Visible tools are identical across source and restricted forks; policy
    // is carried by one canonical ToolPermissions block and dispatch authorization.
    for input in &inputs {
        assert_eq!(
            input.tool_names(),
            vec!["generic_alpha".to_owned(), "generic_beta".to_owned()]
        );
    }
    assert_eq!(inputs[0].system_sections(), inputs[1].system_sections());
    assert_eq!(inputs[0].system_sections(), inputs[2].system_sections());
    assert!(tool_permission_notes(&inputs[0]).is_empty());
    for restricted_input in &inputs[1..] {
        let notes = tool_permission_notes(restricted_input);
        assert!(!notes.is_empty());
        assert!(notes.iter().any(|note| {
            note.contains("allowed tools: generic_alpha")
                && note.contains("forbidden tools: generic_beta")
        }));
    }
    let shared4 =
        assert_full_shared_prefix_invariant(&inputs[1], &inputs[2], 4, "<generic_static>");
    assert!(shared4.total_bytes() > 0);
    // Source and restricted fork also share system/tools and the first
    // canonical message; permission blocks only diverge after shared history.
    let source_prefix = provider_prefix(&inputs[0]);
    let restricted_prefix = provider_prefix(&inputs[1]);
    assert_eq!(source_prefix.system, restricted_prefix.system);
    assert_eq!(source_prefix.tools, restricted_prefix.tools);
    assert_eq!(source_prefix.messages[0], restricted_prefix.messages[0]);
    kernel.shutdown().unwrap();
}

#[test]
fn recall_and_collector_forks_share_source_prefix_with_canonical_permission_inv_mod_5() {
    // INV-MOD-5 / INV-HIST-4: recall and collector are normal Full ForkFrom
    // forks. They inherit the source static system prompt/usage, identical
    // visible tools, and the complete shared history prefix from their capture
    // point; task instruction and permission note appear only after it.
    let home = TempHome::new();
    let clock = Arc::new(ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let bot_id = ids.as_ref().clone().next_bot_id();
    seed_memory(&home.dir, &bot_id);
    let driver = ScriptDriver::new();
    let storage = Storage::open_with_options(
        home.db_path(),
        StorageOptions {
            queue_capacity: 4096,
            manual_writer: false,
        },
    )
    .expect("storage");
    let clock_trait: Arc<dyn HostClock> = Arc::clone(&clock) as Arc<dyn HostClock>;
    let ids_trait: Arc<dyn IdGenerator> = Arc::clone(&ids) as Arc<dyn IdGenerator>;
    let ports = KernelPorts::new(
        storage,
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
        clock_trait,
        ids_trait,
        RuntimeHostConfig::default(),
    )
    .with_background_driver(Some(Arc::clone(&driver) as Arc<dyn ModelDriver>))
    .expect("background driver");
    let hook_host = ports.hook_host();
    let history: Arc<dyn HistorySource> = Arc::new(ports.history_port());
    let memory = MemorySubsystem::new(
        MemoryConfig::default(),
        home.dir.clone(),
        hook_host,
        history,
    )
    .expect("memory");
    let factories: Vec<Arc<dyn PluginFactory>> =
        vec![agos_bot::MemoryPluginFactory::shared(Arc::new(memory))];
    let kernel = assemble_with_plugins(ports, &home, factories);
    assert_eq!(kernel.create_bot(None, None).expect("bot"), bot_id);

    driver.push("main", Reply::Text("turn one answer".to_owned()));
    driver.push("main", Reply::Text("turn two answer".to_owned()));
    for _ in 0..2 {
        driver.push(
            "recall",
            Reply::Text(r#"{"relevant":[],"missing":null}"#.to_owned()),
        );
        driver.push(
            "collect",
            Reply::Text(r#"{"summary":"turn","writes":[],"layout":null}"#.to_owned()),
        );
    }
    let source = kernel
        .create_thread(&bot_id, Some("source".to_owned()), None)
        .expect("source");
    kernel
        .send(&source, make_item(&ids, &clock, "source turn one"))
        .unwrap();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &source,
        "turn one answer"
    ));
    wait_idle(&kernel);
    kernel
        .send(&source, make_item(&ids, &clock, "source turn two"))
        .unwrap();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &source,
        "turn two answer"
    ));
    wait_idle(&kernel);

    let main_inputs = driver.inputs("main");
    let recall_inputs = driver.inputs("recall");
    let collect_inputs = driver.inputs("collect");
    assert_eq!(main_inputs.len(), 2);
    assert_eq!(recall_inputs.len(), 2);
    assert_eq!(collect_inputs.len(), 2);

    // Recall turn 1 forks before activation: shared history 0, system+tools
    // identical; recall instruction/permission tail after the prefix.
    assert_full_shared_prefix_invariant(
        &main_inputs[0],
        &recall_inputs[0],
        0,
        "<agos_memory_usage>",
    );
    // Recall turn 2 forks after source turn 1 settled: shared history 3
    // canonical messages (user, MemoryContext block, assistant answer).
    assert_full_shared_prefix_invariant(
        &main_inputs[1],
        &recall_inputs[1],
        3,
        "<agos_memory_usage>",
    );
    // Collector turn 1 forks at source root-turn end: full shared history 3.
    assert_full_shared_prefix_invariant(
        &main_inputs[1],
        &collect_inputs[0],
        3,
        "<agos_memory_usage>",
    );

    for fork_input in recall_inputs.iter().chain(collect_inputs.iter()) {
        assert_eq!(fork_input.tool_names().len(), 4);
        let notes = tool_permission_notes(fork_input);
        assert!(!notes.is_empty());
        assert!(notes.iter().any(|note| {
            note.contains("allowed tools: memory_list") && note.contains("forbidden tools: none")
        }));
        // Special blocks are canonical single-block messages, never mixed text.
        for message in fork_input.messages() {
            for block in &message.content {
                if matches!(block, ContentBlock::Special(_)) {
                    assert_eq!(message.content.len(), 1);
                }
            }
        }
    }
    assert!(memory_context_bodies_of(&recall_inputs[0]).is_empty());
    assert_eq!(memory_context_bodies_of(&recall_inputs[1]).len(), 1);
    assert_eq!(memory_context_bodies_of(&collect_inputs[0]).len(), 1);
    assert_eq!(memory_context_bodies_of(&collect_inputs[1]).len(), 1);
    for source_input in &main_inputs {
        assert!(tool_permission_notes(source_input).is_empty());
    }
    kernel.shutdown().unwrap();
}

#[test]
fn user_fork_cache_prefix_system_tools_shared_history_invariant_inv_mod_5() {
    // INV-MOD-5 / INV-HIST-4: User source and user fork (including fork-of-fork)
    // keep byte-identical provider prefix system -> tools -> shared history;
    // dynamic canonical MemoryContext blocks and fork/new messages stay after shared history;
    // tool continuation/retry do not alter the shared prefix.
    let home = TempHome::new();
    let clock = Arc::new(ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let bot_id = ids.as_ref().clone().next_bot_id();
    seed_memory(&home.dir, &bot_id);
    let driver = ScriptDriver::new();
    let storage = Storage::open_with_options(
        home.db_path(),
        StorageOptions {
            queue_capacity: 4096,
            manual_writer: false,
        },
    )
    .expect("storage");
    let clock_trait: Arc<dyn HostClock> = Arc::clone(&clock) as Arc<dyn HostClock>;
    let ids_trait: Arc<dyn IdGenerator> = Arc::clone(&ids) as Arc<dyn IdGenerator>;
    let ports = KernelPorts::new(
        storage,
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
        clock_trait,
        ids_trait,
        RuntimeHostConfig::default(),
    )
    .with_background_driver(Some(Arc::clone(&driver) as Arc<dyn ModelDriver>))
    .expect("background driver");
    let hook_host = ports.hook_host();
    let history: Arc<dyn HistorySource> = Arc::new(ports.history_port());
    let memory = MemorySubsystem::new(
        MemoryConfig::default(),
        home.dir.clone(),
        hook_host,
        history,
    )
    .expect("memory");
    let factories: Vec<Arc<dyn PluginFactory>> =
        vec![agos_bot::MemoryPluginFactory::shared(Arc::new(memory))];
    let kernel = assemble_with_plugins(ports, &home, factories);
    assert_eq!(kernel.create_bot(None, None).expect("bot"), bot_id);

    let source_one = make_item(&ids, &clock, "source question one");
    let source_two = make_item(&ids, &clock, "source question two");
    let fork_one = make_item(&ids, &clock, "fork question one");
    let fork_two = make_item(&ids, &clock, "fork question two");
    let fork_three = make_item(&ids, &clock, "fork question three");
    let fork2_one = make_item(&ids, &clock, "fork2 question");

    // Main replies in strict request order.
    driver.push(
        "main",
        Reply::Error(
            ModelError::failed("temporary glitch")
                .with_retryable(true)
                .with_retry_after_ms(Some(10)),
        ),
    );
    driver.push(
        "main",
        Reply::ToolCalls(vec![(
            "memory_list".to_owned(),
            "{\"kind\":\"facts\"}".to_owned(),
        )]),
    );
    driver.push("main", Reply::Text("source answer".to_owned()));
    driver.push("main", Reply::Text("source second".to_owned()));
    driver.push("main", Reply::Text("fork answer".to_owned()));
    driver.push("main", Reply::Text("fork follow answer".to_owned()));
    driver.push("main", Reply::Text("fork third".to_owned()));
    driver.push("main", Reply::Text("fork2 answer".to_owned()));
    for _ in 0..6 {
        driver.push(
            "recall",
            Reply::Text(r#"{"relevant":[],"missing":null}"#.to_owned()),
        );
    }
    driver.push(
        "collect",
        Reply::Text(r#"{"summary":"first turn","writes":[],"layout":null}"#.to_owned()),
    );
    driver.push(
        "collect",
        Reply::Text(add_fact_json(
            &source_two.id,
            "New fact",
            "User likes coffee",
        )),
    );
    for _ in 0..4 {
        driver.push(
            "collect",
            Reply::Text(r#"{"summary":"turn","writes":[],"layout":null}"#.to_owned()),
        );
    }

    let source = kernel
        .create_thread(&bot_id, Some("source".to_owned()), None)
        .expect("source");
    kernel.send(&source, source_one).unwrap();
    // Wait until the retryable error is queued, advance injected clock, then finish root turn one.
    assert!(wait_until(Duration::from_secs(5), || {
        kernel
            .scheduler_metrics()
            .expect("metrics")
            .queues
            .retry_wait
            == 1
    }));
    clock.advance_ms(100);
    kernel.notify_clock_changed();
    assert!(wait_final_text(&kernel, &bot_id, &source, "source answer"));
    wait_idle(&kernel);

    // Create a User fork after the shared history exists (4 messages).
    let fork1 = kernel
        .fork_thread(source.clone(), ForkOptions::default())
        .expect("user fork");
    let fork1_info = kernel.get_thread(&fork1).unwrap();
    assert_eq!(fork1_info.origin, ThreadOrigin::User);
    assert_eq!(fork1_info.visibility, ThreadVisibility::Public);

    // Source continues; collector commits a new memory entry during this turn.
    kernel.send(&source, source_two).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &source, "source second"));
    wait_idle(&kernel);

    // Fork first turn sees the newer dynamic memory snapshot.
    kernel.send(&fork1, fork_one).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &fork1, "fork answer"));
    wait_idle(&kernel);

    // Fork follow-up turn; then fork-of-fork is created from fork1's history.
    kernel.send(&fork1, fork_two).unwrap();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &fork1,
        "fork follow answer"
    ));
    wait_idle(&kernel);
    let fork2 = kernel
        .fork_thread(fork1.clone(), ForkOptions::default())
        .expect("fork of fork");
    assert_eq!(
        kernel.get_thread(&fork2).unwrap().origin,
        ThreadOrigin::User
    );
    kernel.send(&fork1, fork_three).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &fork1, "fork third"));
    wait_idle(&kernel);
    kernel.send(&fork2, fork2_one).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &fork2, "fork2 answer"));
    wait_idle(&kernel);

    let inputs = driver.inputs("main");
    assert_eq!(inputs.len(), 8, "captured main requests: {inputs:?}");
    assert!(text_of(&inputs[0]).contains("source question one"));
    assert_eq!(inputs[0].fingerprint(), inputs[1].fingerprint());
    assert!(text_of(&inputs[2]).contains("source question one"));
    assert!(text_of(&inputs[3]).contains("source question two"));
    assert!(text_of(&inputs[4]).contains("fork question one"));
    assert!(text_of(&inputs[5]).contains("fork question two"));
    assert!(text_of(&inputs[6]).contains("fork question three"));
    assert!(text_of(&inputs[7]).contains("fork2 question"));

    // Retry resends the exact same provider prefix.
    let retry_match =
        match_cache_prefix(&provider_prefix(&inputs[0]), &provider_prefix(&inputs[1]));
    assert_eq!(retry_match.first_diff_layer, CacheDiffLayer::None);
    assert_eq!(retry_match.cache_hit_ratio, 1.0);
    assert_eq!(
        retry_match.matched_prefix_bytes,
        retry_match.total_prefix_bytes
    );

    // Tool continuation keeps system/tools and the frozen canonical MemoryContext prefix.
    let source_first = provider_prefix(&inputs[0]);
    let source_tool = provider_prefix(&inputs[2]);
    assert_eq!(source_first.system, source_tool.system);
    assert_eq!(source_first.tools, source_tool.tools);
    assert_eq!(source_first.messages[0], source_tool.messages[0]);
    assert_eq!(
        memory_context_bodies_of(&inputs[0]),
        memory_context_bodies_of(&inputs[2])
    );
    assert_eq!(
        latest_memory_context_of(&inputs[0]),
        latest_memory_context_of(&inputs[2])
    );
    let tool_match = match_cache_prefix(&source_first, &source_tool);
    assert_eq!(tool_match.first_diff_layer, CacheDiffLayer::Messages);
    assert_eq!(tool_match.first_diff_segment, Some(2));
    assert_eq!(tool_match.matched_prefix_segments, 4);
    assert_eq!(
        tool_match.matched_prefix_bytes,
        source_first.system.len() as u64
            + source_first.tools.len() as u64
            + source_first.messages[0].len() as u64
            + source_first.messages[1].len() as u64
    );

    // Shared prefix between source follow-up and fork first request = 5
    // canonical history messages (including the source MemoryContext block).
    let source_follow = &inputs[3];
    let fork_first = &inputs[4];
    assert_eq!(memory_context_bodies_of(source_follow).len(), 1);
    assert_eq!(memory_context_bodies_of(fork_first).len(), 2);
    assert_ne!(
        latest_memory_context_of(source_follow),
        latest_memory_context_of(fork_first),
        "fork first turn appends a newer changed MemoryContext snapshot"
    );
    assert_eq!(
        source_follow.system_sections().len(),
        1,
        "source and fork share static system usage"
    );
    assert_eq!(
        fork_first.system_sections(),
        source_follow.system_sections(),
        "static system sections are identical across User threads"
    );
    assert_eq!(source_follow.tool_names(), fork_first.tool_names());
    assert_eq!(source_follow.tool_names().len(), 4);
    assert_eq!(fork_first.tool_names().len(), 4);
    for tool in [
        "memory_list",
        "memory_read",
        "memory_search",
        "memory_read_history",
    ] {
        assert!(
            source_follow.tool_names().iter().any(|name| name == tool),
            "missing tool {tool}"
        );
    }
    let shared5 =
        assert_full_shared_prefix_invariant(source_follow, fork_first, 5, "<agos_memory_usage>");
    assert!(
        shared5.total_bytes() > 0,
        "shared system+tools+history prefix must be non-empty"
    );

    // A changed canonical MemoryContext block only appears after shared history.
    let source_follow_prefix = provider_prefix(source_follow);
    let fork_first_prefix = provider_prefix(fork_first);
    assert_eq!(source_follow_prefix.system, fork_first_prefix.system);
    assert_eq!(source_follow_prefix.tools, fork_first_prefix.tools);
    assert_eq!(
        source_follow_prefix.messages[..5],
        fork_first_prefix.messages[..5]
    );
    assert_ne!(
        source_follow_prefix.messages.last(),
        fork_first_prefix.messages.last(),
        "new canonical memory block bytes differ after shared history"
    );

    // Fork follow-up and fork-of-fork share fork1's history prefix, including
    // the wake-sync MemoryChange and MemoryContext blocks appended in fork1's own tail.
    let shared11 =
        assert_full_shared_prefix_invariant(&inputs[6], &inputs[7], 12, "<agos_memory_usage>");
    assert!(shared11.total_bytes() > shared5.total_bytes());

    // The fork's first/follow/third requests all keep the source 5-message shared prefix.
    let fork_follow = provider_prefix(&inputs[5]);
    assert_eq!(
        fork_follow.with_message_prefix(5).messages,
        shared5.messages
    );
    assert_eq!(fork_follow.system, shared5.system);
    assert_eq!(fork_follow.tools, shared5.tools);

    kernel.shutdown().unwrap();
}
