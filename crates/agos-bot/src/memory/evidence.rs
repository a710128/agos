//! Evidence resolution and history port adaptation for the memory subsystem.
//!
//! Spec: docs/architecture/memory-retrieval.md

use crate::memory::batch::{EvidenceResolver, EvidenceSource};
use crate::memory::model::is_valid_evidence_ref;
use crate::memory::tools::{HistoryPort, HistoryPortError};
use agos_domain::{BotId, MessageId, MessageSource, ThreadId, TurnSettled};
use agos_thread::{HistorySource, HistorySourceError};
use std::sync::Arc;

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

pub(super) struct HistoryEvidenceResolver {
    pub(super) history: Arc<dyn HistoryPort>,
}

impl EvidenceResolver for HistoryEvidenceResolver {
    fn resolve(&self, bot_id: &BotId, evidence: &str) -> EvidenceSource {
        if evidence.starts_with("msg_") {
            let Ok(threads) = self.history.bot_threads(bot_id) else {
                return EvidenceSource::Unavailable;
            };
            let mut saw_assistant = false;
            let mut had_unavailable = false;
            for thread_id in threads {
                match self.history.thread_history(bot_id, &thread_id) {
                    Ok(history) => {
                        for message in history.iter_messages() {
                            if message.id.as_str() == evidence {
                                return match message.source {
                                    MessageSource::User | MessageSource::Client { .. } => {
                                        EvidenceSource::UserOrClient
                                    }
                                    _ => EvidenceSource::AssistantOnly,
                                };
                            }
                            if matches!(
                                message.source,
                                MessageSource::Model | MessageSource::Tool { .. }
                            ) {
                                saw_assistant = true;
                            }
                        }
                    }
                    Err(HistoryPortError::Unavailable(_)) => had_unavailable = true,
                    Err(_) => {}
                }
            }
            if had_unavailable && !saw_assistant {
                EvidenceSource::Unavailable
            } else {
                EvidenceSource::Missing
            }
        } else if evidence.starts_with("turn_") {
            let Ok(threads) = self.history.bot_threads(bot_id) else {
                return EvidenceSource::Unavailable;
            };
            let mut had_unavailable = false;
            for thread_id in threads {
                let history = match self.history.thread_history(bot_id, &thread_id) {
                    Ok(history) => history,
                    Err(HistoryPortError::Unavailable(_)) => {
                        had_unavailable = true;
                        continue;
                    }
                    Err(_) => continue,
                };
                let mut trigger: Option<MessageId> = None;
                for event in history.iter_events() {
                    match &event.payload {
                        agos_domain::EventPayload::ModelRequested(payload)
                            if payload.turn_id.as_str() == evidence =>
                        {
                            trigger = Some(payload.trigger_message_id.clone());
                        }
                        agos_domain::EventPayload::ModelFailed(payload)
                            if payload.turn_id.as_str() == evidence =>
                        {
                            trigger = Some(payload.trigger_message_id.clone());
                        }
                        _ => {}
                    }
                }
                if let Some(trigger) = trigger {
                    for message in history.iter_messages() {
                        if message.id == trigger {
                            return match message.source {
                                MessageSource::User | MessageSource::Client { .. } => {
                                    EvidenceSource::UserOrClient
                                }
                                _ => EvidenceSource::AssistantOnly,
                            };
                        }
                    }
                    return EvidenceSource::AssistantOnly;
                }
            }
            if had_unavailable {
                EvidenceSource::Unavailable
            } else {
                EvidenceSource::Missing
            }
        } else {
            let _ = is_valid_evidence_ref(evidence);
            EvidenceSource::Missing
        }
    }
}
