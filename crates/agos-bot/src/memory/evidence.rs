//! Evidence resolution and history port adaptation for the memory subsystem.
//!
//! Spec: docs/architecture/memory-retrieval.md

use crate::memory::batch::{EvidenceResolver, EvidenceSource};
use crate::memory::model::is_valid_evidence_ref;
use crate::memory::tools::{HistoryPort, HistoryPortError};
use agos_domain::{
    BotId, ContentBlock, EventPayload, Message, MessageSource, ThreadId, TurnSettled,
};
use agos_thread::{HistorySource, HistorySourceError};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

pub(super) struct HistorySourceAdapter {
    pub(super) inner: Arc<dyn HistorySource>,
}

fn map_source_error(error: HistorySourceError) -> HistoryPortError {
    match error {
        HistorySourceError::NotFound => HistoryPortError::NotFound,
        HistorySourceError::Forbidden => HistoryPortError::Forbidden,
        HistorySourceError::Unavailable(message) => HistoryPortError::Unavailable(message),
    }
}

impl HistoryPort for HistorySourceAdapter {
    fn thread_history(
        &self,
        bot_id: &BotId,
        thread_id: &ThreadId,
    ) -> Result<agos_domain::LogicalHistory, HistoryPortError> {
        self.inner
            .thread_history(bot_id, thread_id)
            .map_err(map_source_error)
    }

    fn bot_threads(&self, bot_id: &BotId) -> Result<Vec<ThreadId>, HistoryPortError> {
        self.inner.bot_threads(bot_id).map_err(map_source_error)
    }

    fn settled_root_turns(&self, bot_id: &BotId) -> Result<Vec<TurnSettled>, HistoryPortError> {
        self.inner.settled_turns(bot_id).map_err(map_source_error)
    }
}

#[derive(Default)]
struct EvidenceIndex {
    messages: BTreeMap<String, EvidenceSource>,
    turns: BTreeMap<String, EvidenceSource>,
    unavailable: bool,
}

fn classify_message(message: &Message) -> EvidenceSource {
    if message
        .content
        .iter()
        .any(|block| matches!(block, ContentBlock::Special(_)))
    {
        return EvidenceSource::AssistantOnly;
    }
    match &message.source {
        MessageSource::User | MessageSource::Client { .. } => EvidenceSource::UserOrClient,
        _ => EvidenceSource::AssistantOnly,
    }
}

pub(super) struct HistoryEvidenceResolver {
    pub(super) history: Arc<dyn HistoryPort>,
    cache: Mutex<BTreeMap<BotId, EvidenceIndex>>,
}

impl HistoryEvidenceResolver {
    pub(super) fn new(history: Arc<dyn HistoryPort>) -> Self {
        Self {
            history,
            cache: Mutex::new(BTreeMap::new()),
        }
    }

    fn build_index(&self, bot_id: &BotId) -> Option<EvidenceIndex> {
        let threads = self.history.bot_threads(bot_id).ok()?;
        let mut index = EvidenceIndex::default();
        for thread_id in threads {
            let history = match self.history.thread_history(bot_id, &thread_id) {
                Ok(history) => history,
                Err(HistoryPortError::Unavailable(_)) => {
                    index.unavailable = true;
                    continue;
                }
                Err(_) => continue,
            };
            let mut local_sources: BTreeMap<String, EvidenceSource> = BTreeMap::new();
            for message in history.iter_messages() {
                let classification = classify_message(message);
                let key = message.id.as_str().to_owned();
                local_sources.entry(key.clone()).or_insert(classification);
                index.messages.entry(key).or_insert(classification);
            }
            for event in history.iter_events() {
                let turn_id = match &event.payload {
                    EventPayload::ModelRequested(payload) => &payload.turn_id,
                    EventPayload::ModelFailed(payload) => &payload.turn_id,
                    _ => continue,
                };
                let trigger = match &event.payload {
                    EventPayload::ModelRequested(payload) => &payload.trigger_message_id,
                    EventPayload::ModelFailed(payload) => &payload.trigger_message_id,
                    _ => continue,
                };
                let classification = local_sources
                    .get(trigger.as_str())
                    .copied()
                    .unwrap_or(EvidenceSource::AssistantOnly);
                index
                    .turns
                    .entry(turn_id.as_str().to_owned())
                    .or_insert(classification);
            }
        }
        Some(index)
    }

    fn lookup(index: &EvidenceIndex, evidence: &str) -> Option<EvidenceSource> {
        if evidence.starts_with("msg_") {
            index.messages.get(evidence).copied()
        } else if evidence.starts_with("turn_") {
            index.turns.get(evidence).copied()
        } else {
            None
        }
    }
}

impl EvidenceResolver for HistoryEvidenceResolver {
    fn resolve(&self, bot_id: &BotId, evidence: &str) -> EvidenceSource {
        if !evidence.starts_with("msg_") && !evidence.starts_with("turn_") {
            return EvidenceSource::Missing;
        }
        if !is_valid_evidence_ref(evidence) {
            return EvidenceSource::Missing;
        }
        let cached_found = {
            let cache = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            cache
                .get(bot_id)
                .and_then(|cached| Self::lookup(cached, evidence))
        };
        if let Some(found) = cached_found {
            return found;
        }
        // A miss may be a newly appended message/turn; rebuild once before
        // deciding the target is missing or history is unavailable.
        let Some(index) = self.build_index(bot_id) else {
            return EvidenceSource::Unavailable;
        };
        let result = Self::lookup(&index, evidence).unwrap_or(if index.unavailable {
            EvidenceSource::Unavailable
        } else {
            EvidenceSource::Missing
        });
        self.cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(bot_id.clone(), index);
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_domain::{
        ContentBlock, DeterministicIdGenerator, EventEnvelope, HistorySegment, IdGenerator,
        ItemType, LogicalHistory, Message, MessageId, ModelRequestedPayload, Provenance, Timestamp,
        TurnId,
    };
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    struct FakeHistory {
        owner: BotId,
        histories: Mutex<BTreeMap<ThreadId, LogicalHistory>>,
        calls: AtomicUsize,
        unavailable: AtomicBool,
    }

    impl FakeHistory {
        fn new(owner: BotId) -> Arc<Self> {
            Arc::new(Self {
                owner,
                histories: Mutex::new(BTreeMap::new()),
                calls: AtomicUsize::new(0),
                unavailable: AtomicBool::new(false),
            })
        }

        fn set_thread(&self, thread: ThreadId, history: LogicalHistory) {
            self.histories.lock().unwrap().insert(thread, history);
        }
    }

    impl HistoryPort for FakeHistory {
        fn thread_history(
            &self,
            bot_id: &BotId,
            thread_id: &ThreadId,
        ) -> Result<LogicalHistory, HistoryPortError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if bot_id != &self.owner {
                return Err(HistoryPortError::Forbidden);
            }
            if self.unavailable.load(Ordering::SeqCst) {
                return Err(HistoryPortError::Unavailable("down".to_owned()));
            }
            self.histories
                .lock()
                .unwrap()
                .get(thread_id)
                .cloned()
                .ok_or(HistoryPortError::NotFound)
        }

        fn bot_threads(&self, bot_id: &BotId) -> Result<Vec<ThreadId>, HistoryPortError> {
            if bot_id != &self.owner {
                return Err(HistoryPortError::Forbidden);
            }
            Ok(self.histories.lock().unwrap().keys().cloned().collect())
        }
    }

    fn make_history(
        ids: &DeterministicIdGenerator,
        owner: ThreadId,
        messages: Vec<Message>,
        turn: &TurnId,
        trigger: &MessageId,
    ) -> LogicalHistory {
        let now = Timestamp::from_unix_millis(1_700_000_000_000);
        let event = EventEnvelope::for_thread(
            ids.next_bot_id(),
            owner.clone(),
            now,
            EventPayload::ModelRequested(ModelRequestedPayload {
                turn_id: turn.clone(),
                trigger_message_id: trigger.clone(),
                reply_message_id: ids.next_message_id(),
                message_ids: Vec::new(),
            }),
        );
        let segment = Arc::new(HistorySegment::new(
            ids.next_segment_id(),
            owner,
            None,
            vec![event],
            messages,
        ));
        LogicalHistory::from_segment(segment)
    }

    #[test]
    fn evidence_index_caches_lookups_rebuilds_on_miss_and_fails_closed() {
        // Evidence resolves user/client vs assistant-only/turn refs via a cached
        // per-bot index; misses rebuild for new messages and unavailable stays fail-closed.
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let bot = ids.next_bot_id();
        let thread = ids.next_thread_id();
        let now = Timestamp::from_unix_millis(1_700_000_000_000);
        let user_msg = Message::from_parts(
            ids.next_message_id(),
            thread.clone(),
            MessageSource::User,
            Some(ItemType::User),
            vec![ContentBlock::text("hello", Provenance::User)],
            true,
            "u1",
            None,
            now,
        );
        let assistant_msg = Message::new(
            ids.next_message_id(),
            thread.clone(),
            MessageSource::Model,
            vec![ContentBlock::text(
                "answer",
                Provenance::Model {
                    driver: "mock".to_owned(),
                    model: "mock".to_owned(),
                },
            )],
            false,
            "a1",
            now,
        );
        let turn = ids.next_turn_id();
        let history = make_history(
            &ids,
            thread.clone(),
            vec![user_msg.clone(), assistant_msg.clone()],
            &turn,
            &user_msg.id,
        );
        let fake = FakeHistory::new(bot.clone());
        fake.set_thread(thread.clone(), history);
        let resolver = HistoryEvidenceResolver::new(Arc::clone(&fake) as Arc<dyn HistoryPort>);

        assert_eq!(
            resolver.resolve(&bot, user_msg.id.as_str()),
            EvidenceSource::UserOrClient
        );
        assert_eq!(fake.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            resolver.resolve(&bot, assistant_msg.id.as_str()),
            EvidenceSource::AssistantOnly
        );
        assert_eq!(
            resolver.resolve(&bot, turn.as_str()),
            EvidenceSource::UserOrClient
        );
        assert_eq!(
            fake.calls.load(Ordering::SeqCst),
            1,
            "cache hit must not rescan history"
        );

        // A new message appearing later is found via one rebuild on miss.
        let later = Message::from_parts(
            ids.next_message_id(),
            thread.clone(),
            MessageSource::Client {
                client_id: "cli".to_owned(),
            },
            Some(ItemType::User),
            vec![ContentBlock::text(
                "later",
                Provenance::Client {
                    client_id: "cli".to_owned(),
                },
            )],
            true,
            "u2",
            None,
            now,
        );
        let mut messages = vec![user_msg.clone(), assistant_msg.clone()];
        messages.push(later.clone());
        let updated = make_history(&ids, thread.clone(), messages, &turn, &user_msg.id);
        fake.set_thread(thread.clone(), updated);
        assert_eq!(
            resolver.resolve(&bot, later.id.as_str()),
            EvidenceSource::UserOrClient
        );
        assert_eq!(fake.calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            resolver.resolve(&bot, later.id.as_str()),
            EvidenceSource::UserOrClient
        );
        assert_eq!(fake.calls.load(Ordering::SeqCst), 2);

        // Unknown refs rebuild and then report Missing; unavailable history fails closed.
        let unknown = ids.next_message_id();
        assert_eq!(
            resolver.resolve(&bot, unknown.as_str()),
            EvidenceSource::Missing
        );
        assert_eq!(fake.calls.load(Ordering::SeqCst), 3);
        assert_eq!(resolver.resolve(&bot, "bad_ref"), EvidenceSource::Missing);
        assert_eq!(fake.calls.load(Ordering::SeqCst), 3);
        fake.unavailable.store(true, Ordering::SeqCst);
        assert_eq!(
            resolver.resolve(&bot, unknown.as_str()),
            EvidenceSource::Unavailable
        );
        // The unknown-answer path also fails closed when history is unavailable.
        assert_eq!(
            resolver.resolve(&bot, "/tmp/msg_1"),
            EvidenceSource::Missing
        );
    }
}
