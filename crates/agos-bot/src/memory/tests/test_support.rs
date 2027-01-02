//! Shared deterministic fixtures for memory subsystem tests.

use crate::memory::batch::{
    Batch, BatchActor, EntryDraft, EvidenceResolver, EvidenceSource, MemoryOp,
};
use crate::memory::config::MemoryConfig;
use crate::memory::fs as memio;
use crate::memory::journal::JournalLine;
use crate::memory::model::{EntryOrigin, PagePath};
use crate::memory::state::JOURNAL_SCHEMA_VERSION;
use crate::memory::store::{BotStore, MemoryView};
use agos_domain::{
    BotId, DeterministicIdGenerator, IdGenerator, RootTurnKey, ThreadId, TurnOutcome,
};
use std::collections::BTreeMap;
use std::sync::Arc;

pub struct Fixture {
    pub home: memio::TempHome,
    pub ids: DeterministicIdGenerator,
}

impl Fixture {
    pub fn new(tag: &str) -> Self {
        Self {
            home: memio::TempHome::new(tag),
            ids: DeterministicIdGenerator::new(1_700_000_000_000),
        }
    }

    pub fn bot_id(&self) -> BotId {
        self.ids.next_bot_id()
    }

    pub fn msg_id(&self) -> String {
        self.ids.next_message_id().to_string()
    }

    pub fn turn_id(&self) -> String {
        self.ids.next_turn_id().to_string()
    }

    pub fn thread_id(&self) -> ThreadId {
        self.ids.next_thread_id()
    }
}

pub struct AcceptAllResolver;

impl EvidenceResolver for AcceptAllResolver {
    fn resolve(&self, _bot_id: &BotId, _evidence: &str) -> EvidenceSource {
        EvidenceSource::UserOrClient
    }
}

pub struct FakeResolver {
    pub user_refs: std::sync::Mutex<std::collections::BTreeSet<String>>,
    pub assistant_refs: std::sync::Mutex<std::collections::BTreeSet<String>>,
    pub unavailable: bool,
}

impl FakeResolver {
    pub fn accepting() -> Self {
        Self {
            user_refs: std::sync::Mutex::new(std::collections::BTreeSet::new()),
            assistant_refs: std::sync::Mutex::new(std::collections::BTreeSet::new()),
            unavailable: false,
        }
    }

    pub fn with_user(refs: &[&str]) -> Self {
        let resolver = Self::accepting();
        for item in refs {
            resolver
                .user_refs
                .lock()
                .unwrap()
                .insert((*item).to_owned());
        }
        resolver
    }
}

impl EvidenceResolver for FakeResolver {
    fn resolve(&self, _bot_id: &BotId, evidence: &str) -> EvidenceSource {
        if self.unavailable {
            return EvidenceSource::Unavailable;
        }
        if self.user_refs.lock().unwrap().contains(evidence) {
            EvidenceSource::UserOrClient
        } else if self.assistant_refs.lock().unwrap().contains(evidence) {
            EvidenceSource::AssistantOnly
        } else {
            EvidenceSource::Missing
        }
    }
}

pub fn open_store(
    fixture: &Fixture,
    bot_id: &BotId,
    resolver: Arc<dyn EvidenceResolver>,
) -> BotStore {
    BotStore::open(fixture.home.path(), bot_id, resolver).expect("open store")
}

pub fn sample_journal(ids: &DeterministicIdGenerator, date: &str) -> JournalLine {
    JournalLine {
        schema_version: JOURNAL_SCHEMA_VERSION,
        date: date.to_owned(),
        ts_ms: 1_700_000_000_000,
        thread_id: ids.next_thread_id(),
        root_turn_id: ids.next_turn_id(),
        turn_ids: vec![ids.next_turn_id()],
        outcome: TurnOutcome::Completed,
        trigger_message_id: ids.next_message_id(),
        reply_message_id: Some(ids.next_message_id()),
        message_ids: vec![ids.next_message_id()],
        tool_call_ids: vec![ids.next_tool_call_id()],
        summary: "summary".to_owned(),
        evidence: vec![ids.next_message_id().to_string()],
        prompt_version: "collect@4".to_owned(),
    }
}

pub fn add_rule(
    store: &mut BotStore,
    _fixture: &Fixture,
    evidence: &str,
    summary: &str,
) -> crate::memory::store::CommitReport {
    store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("rules.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![evidence.to_owned()],
                    format!("{summary}\nbody"),
                ),
            }]),
        )
        .expect("commit add")
}

pub fn add_entry(
    store: &mut BotStore,
    page: &str,
    evidence: &str,
    body: &str,
) -> crate::memory::store::CommitReport {
    store
        .commit(
            Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse(page).unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![evidence.to_owned()],
                    body,
                ),
            }]),
        )
        .expect("commit add")
}

#[allow(dead_code)]
pub fn model_pages(view: &MemoryView) -> BTreeMap<PagePath, Arc<crate::memory::model::Page>> {
    view.pages().clone()
}

pub fn dummy_root_key(ids: &DeterministicIdGenerator) -> RootTurnKey {
    RootTurnKey {
        thread_id: ids.next_thread_id(),
        trigger_message_id: ids.next_message_id(),
    }
}

pub fn default_config() -> MemoryConfig {
    MemoryConfig::default()
}
