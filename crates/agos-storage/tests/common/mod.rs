#![allow(dead_code)]

use agos_domain::events::*;
use agos_domain::*;
use agos_storage::*;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

/// Isolated temporary directory for database files.
pub struct TempDir {
    pub path: PathBuf,
}

impl TempDir {
    pub fn new() -> Self {
        let id = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        let path = std::env::temp_dir().join(format!(
            "agos-storage-test-{}-{}-{}-{}",
            std::process::id(),
            stamp,
            id,
            "db"
        ));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    pub fn db_path(&self) -> PathBuf {
        self.path.join("agos.sqlite3")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// Deterministic monotonic timestamp source.
pub struct Clock {
    now: u64,
}

impl Clock {
    pub fn new() -> Self {
        Self {
            now: 1_700_000_000_000,
        }
    }

    pub fn next(&mut self) -> Timestamp {
        let value = self.now;
        self.now += 1;
        Timestamp::from_unix_millis(value)
    }
}

impl Default for Clock {
    fn default() -> Self {
        Self::new()
    }
}

pub fn manual_options(capacity: usize) -> StorageOptions {
    StorageOptions {
        queue_capacity: capacity,
        manual_writer: true,
    }
}

pub fn background_options(capacity: usize) -> StorageOptions {
    StorageOptions {
        queue_capacity: capacity,
        manual_writer: false,
    }
}

pub fn open_manual(path: &Path, capacity: usize) -> Storage {
    Storage::open_with_options(path, manual_options(capacity)).expect("open manual storage")
}

pub fn open_manual_memory(capacity: usize) -> Storage {
    Storage::open_in_memory_with_options(manual_options(capacity)).expect("open memory storage")
}

pub fn bot_created(bot_id: &BotId, clock: &mut Clock, priority: u8) -> BotEventBatch {
    BotEventBatch::new(
        bot_id.clone(),
        vec![EventEnvelope::for_bot(
            bot_id.clone(),
            clock.next(),
            EventPayload::BotCreated(BotCreatedPayload {
                name: Some("test-bot".to_owned()),
                priority,
                plugins: Vec::new(),
            }),
        )],
    )
    .expect("valid bot.created batch")
}

pub fn bot_deleted(bot_id: &BotId, clock: &mut Clock) -> BotEventBatch {
    BotEventBatch::new(
        bot_id.clone(),
        vec![EventEnvelope::for_bot(
            bot_id.clone(),
            clock.next(),
            EventPayload::BotDeleted(BotDeletedPayload {
                reason: Some("done".to_owned()),
            }),
        )],
    )
    .expect("valid bot.deleted batch")
}

pub fn thread_batch(
    bot_id: &BotId,
    thread_id: &ThreadId,
    segment_id: SegmentId,
    parent_segment_id: Option<SegmentId>,
    payloads: Vec<EventPayload>,
    clock: &mut Clock,
) -> ThreadEventBatch {
    let events = payloads
        .into_iter()
        .map(|payload| {
            EventEnvelope::for_thread(bot_id.clone(), thread_id.clone(), clock.next(), payload)
        })
        .collect();
    ThreadEventBatch::new_durable(
        thread_id.clone(),
        SegmentMeta {
            segment_id,
            parent_segment_id,
        },
        events,
    )
    .expect("valid durable thread batch")
}

pub fn enqueue_and_flush(storage: &Storage, batch: ThreadEventBatch) {
    assert_eq!(
        storage.enqueue_thread(batch).expect("enqueue accepted"),
        EnqueueOutcome::Accepted
    );
    let step = storage.writer_step().expect("manual writer step");
    assert_eq!(step.outcome, WriteOutcome::Persisted, "batch must persist");
}

pub fn enqueue_bot_and_flush(storage: &Storage, batch: BotEventBatch) {
    assert_eq!(
        storage.enqueue_bot(batch).expect("enqueue accepted"),
        EnqueueOutcome::Accepted
    );
    let step = storage.writer_step().expect("manual writer step");
    assert_eq!(
        step.outcome,
        WriteOutcome::Persisted,
        "bot batch must persist"
    );
}

pub fn setup_bot(storage: &Storage, ids: &DeterministicIdGenerator, clock: &mut Clock) -> BotId {
    let bot_id = ids.next_bot_id();
    enqueue_bot_and_flush(storage, bot_created(&bot_id, clock, 128));
    bot_id
}

pub fn text_blocks(text: &str, provenance: Provenance) -> Vec<ContentBlock> {
    vec![ContentBlock::text(text, provenance)]
}

#[allow(clippy::too_many_arguments)]
pub fn inbox_payloads(
    item_id: &MessageId,
    thread_id: &ThreadId,
    item_type: ItemType,
    delivery: Delivery,
    wake: bool,
    source: MessageSource,
    content: Vec<ContentBlock>,
    metadata: Option<JsonValue>,
    clock: &mut Clock,
) -> Vec<EventPayload> {
    let ts = clock.next();
    let dedup_key = item_id.as_str().to_owned();
    let item = InboxItem::from_parts(
        item_id.clone(),
        item_type,
        delivery,
        wake,
        source.clone(),
        content.clone(),
        dedup_key.clone(),
        metadata.clone(),
        ts,
    );
    let message = Message::from_parts(
        item_id.clone(),
        thread_id.clone(),
        source,
        Some(item_type),
        content,
        wake,
        dedup_key,
        metadata,
        ts,
    );
    vec![
        EventPayload::InboxEnqueued(InboxEnqueuedPayload { item }),
        EventPayload::InboxDelivered(InboxDeliveredPayload {
            inbox_id: item_id.clone(),
            item_type,
            message,
        }),
    ]
}

pub fn user_message_payloads(
    ids: &DeterministicIdGenerator,
    clock: &mut Clock,
    thread_id: &ThreadId,
    text: &str,
    wake: bool,
) -> (MessageId, Vec<EventPayload>) {
    let item_id = ids.next_message_id();
    let payloads = inbox_payloads(
        &item_id,
        thread_id,
        ItemType::User,
        Delivery::Steer,
        wake,
        MessageSource::User,
        text_blocks(text, Provenance::User),
        None,
        clock,
    );
    (item_id, payloads)
}

#[allow(clippy::too_many_arguments)]
pub fn model_reply_payloads(
    ids: &DeterministicIdGenerator,
    clock: &mut Clock,
    thread_id: &ThreadId,
    trigger_id: &MessageId,
    turn_id: &TurnId,
    reply_id: &MessageId,
    text: &str,
    checkpoint: bool,
) -> Vec<EventPayload> {
    let ts = clock.next();
    let content = vec![ContentBlock::text(
        text,
        Provenance::Model {
            driver: "mock".to_owned(),
            model: "mock".to_owned(),
        },
    )];
    let reply = Message::from_parts(
        reply_id.clone(),
        thread_id.clone(),
        MessageSource::Model,
        None,
        content.clone(),
        false,
        "",
        None,
        ts,
    );
    let mut payloads = vec![
        EventPayload::ModelRequested(ModelRequestedPayload {
            turn_id: turn_id.clone(),
            trigger_message_id: trigger_id.clone(),
            reply_message_id: reply_id.clone(),
            message_ids: vec![trigger_id.clone(), reply_id.clone()],
        }),
        EventPayload::ModelResponded(ModelRespondedPayload {
            turn_id: turn_id.clone(),
            reply_message_id: reply_id.clone(),
            content,
            finish_reason: FinishReason::Stop,
            usage: None,
        }),
        EventPayload::MessageAppended(reply),
    ];
    let _ = ids;
    if checkpoint {
        payloads.push(EventPayload::StepCheckpointed(StepCheckpointedPayload {
            turn_id: turn_id.clone(),
            reply_message_id: reply_id.clone(),
            consumed_message_ids: vec![trigger_id.clone()],
        }));
    }
    payloads
}

pub fn tool_failed_payload(call_id: &ToolCallId) -> EventPayload {
    EventPayload::ToolCallFailed(ToolCallFailedPayload {
        call_id: call_id.clone(),
        error: TerminalErrorRef::non_retryable(Some("cancelled".to_owned()), "cancelled"),
    })
}

pub fn tool_result_message_payload(
    ids: &DeterministicIdGenerator,
    clock: &mut Clock,
    thread_id: &ThreadId,
    call_id: &ToolCallId,
    tool_name: &str,
    is_error: bool,
) -> EventPayload {
    let ts = clock.next();
    let _ = ids;
    let message = Message::from_parts(
        ids.next_message_id(),
        thread_id.clone(),
        MessageSource::Tool {
            name: tool_name.to_owned(),
        },
        None,
        vec![ContentBlock::tool_result(
            call_id.clone(),
            "cancelled",
            is_error,
            Provenance::Tool {
                name: tool_name.to_owned(),
            },
        )],
        false,
        call_id.as_str(),
        None,
        ts,
    );
    EventPayload::MessageAppended(message)
}

pub fn create_thread(
    storage: &Storage,
    ids: &DeterministicIdGenerator,
    clock: &mut Clock,
    bot_id: &BotId,
    thread_id: &ThreadId,
    extra_payloads: Vec<EventPayload>,
) -> SegmentId {
    let segment_id = ids.next_segment_id();
    let mut payloads = vec![EventPayload::ThreadCreated(ThreadCreatedPayload {
        title: Some("source".to_owned()),
        parent_thread_id: None,
        priority: 128,

        origin: agos_domain::ThreadOrigin::User,
        created_by_plugin: None,
    })];
    payloads.extend(extra_payloads);
    enqueue_and_flush(
        storage,
        thread_batch(bot_id, thread_id, segment_id.clone(), None, payloads, clock),
    );
    segment_id
}

pub fn append_thread_payloads(
    storage: &Storage,
    ids: &DeterministicIdGenerator,
    clock: &mut Clock,
    bot_id: &BotId,
    thread_id: &ThreadId,
    head: &mut SegmentId,
    payloads: Vec<EventPayload>,
) -> SegmentId {
    let segment_id = ids.next_segment_id();
    enqueue_and_flush(
        storage,
        thread_batch(
            bot_id,
            thread_id,
            segment_id.clone(),
            Some(head.clone()),
            payloads,
            clock,
        ),
    );
    *head = segment_id.clone();
    segment_id
}

pub fn fork_init_batch<F>(
    ids: &DeterministicIdGenerator,
    clock: &mut Clock,
    bot_id: &BotId,
    source_thread: &ThreadId,
    source_head: Option<SegmentId>,
    with_hint: bool,
    closure: F,
) -> (ThreadId, SegmentId, ThreadEventBatch)
where
    F: FnOnce(&ThreadId, &DeterministicIdGenerator, &mut Clock) -> Vec<EventPayload>,
{
    let fork_thread = ids.next_thread_id();
    let segment_id = ids.next_segment_id();
    let mut payloads = vec![
        EventPayload::ThreadCreated(ThreadCreatedPayload {
            title: Some("fork".to_owned()),
            parent_thread_id: Some(source_thread.clone()),
            priority: 128,

            origin: agos_domain::ThreadOrigin::User,
            created_by_plugin: None,
        }),
        EventPayload::ThreadForked(ThreadForkedPayload {
            source_thread_id: source_thread.clone(),
            prefix_head_segment_id: source_head.clone(),
            referenced_active_jobs: Vec::new(),
        }),
    ];
    payloads.extend(closure(&fork_thread, ids, clock));
    if with_hint {
        let item_id = ids.next_message_id();
        let ts = clock.next();
        let content = vec![ContentBlock::text("fork hint", Provenance::System)];
        let item = InboxItem::new(
            item_id.clone(),
            ItemType::Synthetic,
            Delivery::Steer,
            false,
            MessageSource::System,
            content.clone(),
            item_id.as_str(),
            ts,
        );
        let message = Message::from_parts(
            item_id.clone(),
            fork_thread.clone(),
            MessageSource::System,
            Some(ItemType::Synthetic),
            content,
            false,
            item_id.as_str(),
            None,
            ts,
        );
        payloads.push(EventPayload::InboxEnqueued(InboxEnqueuedPayload { item }));
        payloads.push(EventPayload::InboxDelivered(InboxDeliveredPayload {
            inbox_id: item_id,
            item_type: ItemType::Synthetic,
            message,
        }));
    }
    let batch = thread_batch(
        bot_id,
        &fork_thread,
        segment_id.clone(),
        source_head,
        payloads,
        clock,
    );
    (fork_thread, segment_id, batch)
}

pub fn fork_init_simple(
    storage: &Storage,
    ids: &DeterministicIdGenerator,
    clock: &mut Clock,
    bot_id: &BotId,
    source_thread: &ThreadId,
    source_head: Option<SegmentId>,
) -> (ThreadId, SegmentId) {
    let (fork_thread, segment_id, batch) = fork_init_batch(
        ids,
        clock,
        bot_id,
        source_thread,
        source_head,
        true,
        |_, _, _| Vec::new(),
    );
    enqueue_and_flush(storage, batch);
    (fork_thread, segment_id)
}

pub fn thread_delete_payload(reason: &str) -> EventPayload {
    EventPayload::ThreadDeleted(ThreadDeletedPayload {
        reason: Some(reason.to_owned()),
    })
}

pub fn row_delta(before: &StorageCounts, after: &StorageCounts) -> StorageCounts {
    StorageCounts {
        event_log: after.event_log - before.event_log,
        history_segments: after.history_segments - before.history_segments,
        forks: after.forks - before.forks,
        threads: after.threads - before.threads,
        bots: after.bots - before.bots,
        messages: after.messages - before.messages,
        thread_history: after.thread_history - before.thread_history,
        inbox_items: after.inbox_items - before.inbox_items,
        turns: after.turns - before.turns,
        tool_calls: after.tool_calls - before.tool_calls,
        background_jobs: after.background_jobs - before.background_jobs,
        job_wait_consumed: after.job_wait_consumed - before.job_wait_consumed,
        model_requests: after.model_requests - before.model_requests,
        model_responses: after.model_responses - before.model_responses,
        checkpoints: after.checkpoints - before.checkpoints,
        turn_resumes: after.turn_resumes - before.turn_resumes,
        execution_interruptions: after.execution_interruptions - before.execution_interruptions,
        wake_signals: after.wake_signals - before.wake_signals,
    }
}

pub fn total_rows(counts: &StorageCounts) -> u64 {
    counts.event_log
        + counts.history_segments
        + counts.forks
        + counts.threads
        + counts.bots
        + counts.messages
        + counts.thread_history
        + counts.inbox_items
        + counts.turns
        + counts.tool_calls
        + counts.background_jobs
        + counts.job_wait_consumed
        + counts.model_requests
        + counts.model_responses
        + counts.checkpoints
        + counts.turn_resumes
        + counts.execution_interruptions
        + counts.wake_signals
}
