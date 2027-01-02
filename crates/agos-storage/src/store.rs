//! Storage engine, bounded FIFO writer, fail-stop diagnostics, and enqueue handle.
//!
//! Spec: docs/architecture/persistence.md

use crate::error::{Diagnostic, DiagnosticKind, DiagnosticsSnapshot, StorageError};
use crate::projection;
use crate::schema;
use crate::view::{
    DEFAULT_QUEUE_CAPACITY, EnqueueOutcome, StepOutcome, StorageCounts, StorageOptions,
    WriteOutcome,
};
use agos_domain::{BotEventBatch, BotId, ThreadEventBatch, ThreadId};
use rusqlite::{Connection, TransactionBehavior};
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;

const RECENT_DIAGNOSTIC_LIMIT: usize = 256;

pub(crate) enum BatchPayload {
    Thread(ThreadEventBatch),
    Bot(BotEventBatch),
}

struct QueuedItem {
    id: u64,
    payload: BatchPayload,
}

struct QueueState {
    items: VecDeque<QueuedItem>,
    next_id: u64,
    processed_id: u64,
    accepting: bool,
    stop: bool,
    paused: bool,
}

#[derive(Default)]
struct DiagnosticsState {
    degraded_threads: BTreeMap<ThreadId, u64>,
    degraded_bots: BTreeMap<BotId, u64>,
    failed_batches: u64,
    dropped_batches: u64,
    processed_batches: u64,
    next_sequence: u64,
    last_error: Option<Diagnostic>,
    recent: VecDeque<Diagnostic>,
}

struct FaultState {
    fail_nth: Option<u64>,
}

pub(crate) struct Shared {
    pub(crate) conn: Mutex<Connection>,
    pub(crate) database_path: Option<PathBuf>,
    queue: Mutex<QueueState>,
    queue_cond: Condvar,
    diagnostics: Mutex<DiagnosticsState>,
    fault: Mutex<FaultState>,
    queue_capacity: usize,
}

impl Shared {
    fn record_processed(&self) {
        self.diagnostics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .processed_batches += 1;
    }

    pub(crate) fn mark_degraded_thread(&self, thread_id: &ThreadId, threshold_id: u64) {
        self.diagnostics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .degraded_threads
            .entry(thread_id.clone())
            .or_insert(threshold_id);
    }

    fn mark_degraded_bot(&self, bot_id: &BotId, threshold_id: u64) {
        self.diagnostics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .degraded_bots
            .entry(bot_id.clone())
            .or_insert(threshold_id);
    }

    fn record_failure(
        &self,
        thread_id: Option<&ThreadId>,
        bot_id: Option<&BotId>,
        message: String,
    ) {
        let mut diagnostics = self
            .diagnostics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        diagnostics.failed_batches += 1;
        let sequence = diagnostics.next_sequence;
        diagnostics.next_sequence += 1;
        let diagnostic = Diagnostic {
            sequence,
            thread_id: thread_id.cloned(),
            bot_id: bot_id.cloned(),
            kind: DiagnosticKind::WriteFailed,
            message,
        };
        diagnostics.last_error = Some(diagnostic.clone());
        push_recent(&mut diagnostics.recent, diagnostic);
    }

    fn record_drop(
        &self,
        thread_id: Option<&ThreadId>,
        bot_id: Option<&BotId>,
        kind: DiagnosticKind,
        message: String,
    ) {
        let mut diagnostics = self
            .diagnostics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        diagnostics.dropped_batches += 1;
        let sequence = diagnostics.next_sequence;
        diagnostics.next_sequence += 1;
        let diagnostic = Diagnostic {
            sequence,
            thread_id: thread_id.cloned(),
            bot_id: bot_id.cloned(),
            kind,
            message,
        };
        if kind == DiagnosticKind::QueueFull {
            diagnostics.last_error = Some(diagnostic.clone());
        }
        push_recent(&mut diagnostics.recent, diagnostic);
    }

    fn is_accepting(&self) -> bool {
        self.queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .accepting
    }

    fn is_degraded(&self, thread_id: Option<&ThreadId>, bot_id: Option<&BotId>) -> bool {
        let diagnostics = self
            .diagnostics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        thread_id.is_some_and(|id| diagnostics.degraded_threads.contains_key(id))
            || bot_id.is_some_and(|id| diagnostics.degraded_bots.contains_key(id))
    }

    fn is_degraded_for_item(
        &self,
        is_bot_event: bool,
        thread_id: Option<&ThreadId>,
        bot_id: Option<&BotId>,
        item_id: u64,
    ) -> bool {
        let diagnostics = self
            .diagnostics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if is_bot_event {
            bot_id
                .and_then(|id| diagnostics.degraded_bots.get(id))
                .is_some_and(|threshold| item_id > *threshold)
        } else {
            thread_id
                .and_then(|id| diagnostics.degraded_threads.get(id))
                .is_some_and(|threshold| item_id > *threshold)
        }
    }

    fn take_fault(&self) -> Result<(), StorageError> {
        let mut fault = self
            .fault
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match fault.fail_nth {
            None => Ok(()),
            Some(1) => {
                fault.fail_nth = None;
                Err(StorageError::InjectedFault(
                    "injected write failure before commit".to_owned(),
                ))
            }
            Some(remaining) => {
                fault.fail_nth = Some(remaining - 1);
                Ok(())
            }
        }
    }

    fn queued_len(&self) -> usize {
        self.queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .items
            .len()
    }
}

fn push_recent(recent: &mut VecDeque<Diagnostic>, diagnostic: Diagnostic) {
    if recent.len() >= RECENT_DIAGNOSTIC_LIMIT {
        recent.pop_front();
    }
    recent.push_back(diagnostic);
}

fn writer_loop(shared: Arc<Shared>) {
    loop {
        let item = {
            let mut queue = shared
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            loop {
                if queue.stop && queue.items.is_empty() {
                    return;
                }
                if queue.paused && !queue.stop {
                    queue = shared
                        .queue_cond
                        .wait(queue)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    continue;
                }
                if let Some(item) = queue.items.pop_front() {
                    break item;
                }
                if queue.stop {
                    return;
                }
                queue = shared
                    .queue_cond
                    .wait(queue)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        };
        let _ = process_item(&shared, item.id, item.payload);
        let mut queue = shared
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        queue.processed_id = item.id;
        shared.queue_cond.notify_all();
    }
}

fn process_item(shared: &Arc<Shared>, item_id: u64, payload: BatchPayload) -> WriteOutcome {
    let (owner_thread, owner_bot) = match &payload {
        BatchPayload::Thread(batch) => (
            Some(batch.thread_id.clone()),
            batch
                .durable_events()
                .next()
                .map(|event| event.bot_id.clone()),
        ),
        BatchPayload::Bot(batch) => (None, Some(batch.bot_id.clone())),
    };
    let is_bot_event = matches!(payload, BatchPayload::Bot(_));
    if shared.is_degraded_for_item(
        is_bot_event,
        owner_thread.as_ref(),
        owner_bot.as_ref(),
        item_id,
    ) {
        shared.record_drop(
            owner_thread.as_ref(),
            owner_bot.as_ref(),
            DiagnosticKind::DegradedDrop,
            "owner persistence is degraded; queued batch dropped".to_owned(),
        );
        shared.record_processed();
        return WriteOutcome::DroppedDegraded;
    }
    let result: Result<(), StorageError> = (|| {
        let mut conn = shared.conn.lock().map_err(|_| StorageError::LockPoisoned)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        match &payload {
            BatchPayload::Thread(batch) => projection::append_thread_batch(&tx, batch)?,
            BatchPayload::Bot(batch) => projection::append_bot_batch(&tx, batch)?,
        }
        shared.take_fault()?;
        tx.commit()?;
        Ok(())
    })();
    match result {
        Ok(()) => {
            shared.record_processed();
            WriteOutcome::Persisted
        }
        Err(error) => {
            match &payload {
                BatchPayload::Thread(_) => {
                    if let Some(thread_id) = &owner_thread {
                        shared.mark_degraded_thread(thread_id, item_id);
                    }
                }
                BatchPayload::Bot(_) => {
                    if let Some(bot_id) = &owner_bot {
                        shared.mark_degraded_bot(bot_id, item_id);
                    }
                }
            }
            shared.record_failure(owner_thread.as_ref(), owner_bot.as_ref(), error.to_string());
            shared.record_processed();
            WriteOutcome::Failed(error)
        }
    }
}

/// SQLite-backed event log, projections, and global FIFO writer.
///
/// Spec: docs/architecture/persistence.md
pub struct Storage {
    pub(crate) shared: Arc<Shared>,
    writer: Mutex<Option<JoinHandle<()>>>,
    manual_writer: bool,
    queue_capacity: usize,
}

/// Cloneable O(1) synchronous enqueue handle for the storage writer.
#[derive(Clone)]
pub struct StorageEnqueueHandle {
    pub(crate) shared: Arc<Shared>,
}

/// Cloneable shared storage handle for read/auxiliary-table adapters.
#[derive(Clone)]
pub struct StorageHandle {
    pub(crate) shared: Arc<Shared>,
}

impl StorageHandle {
    pub(crate) fn lock_conn(&self) -> Result<std::sync::MutexGuard<'_, Connection>, StorageError> {
        self.shared
            .conn
            .lock()
            .map_err(|_| StorageError::LockPoisoned)
    }
}

impl Storage {
    /// Open or create a storage database at `path` with default options.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        Self::open_with_options(path, StorageOptions::default())
    }

    /// Open or create a storage database at `path` with explicit options.
    pub fn open_with_options(
        path: impl AsRef<Path>,
        options: StorageOptions,
    ) -> Result<Self, StorageError> {
        let path = path.as_ref();
        let conn = Connection::open(path)?;
        Self::from_connection(conn, options, Some(path.to_path_buf()))
    }

    /// Open a fresh in-memory storage database with default options.
    pub fn open_in_memory() -> Result<Self, StorageError> {
        Self::open_in_memory_with_options(StorageOptions::default())
    }

    /// Open a fresh in-memory storage database with explicit options.
    pub fn open_in_memory_with_options(options: StorageOptions) -> Result<Self, StorageError> {
        let conn = Connection::open_in_memory()?;
        Self::from_connection(conn, options, None)
    }

    fn from_connection(
        mut conn: Connection,
        options: StorageOptions,
        database_path: Option<PathBuf>,
    ) -> Result<Self, StorageError> {
        conn.busy_timeout(std::time::Duration::from_millis(5_000))?;
        let _mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
        conn.execute_batch("PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON;")?;
        schema::initialize_or_validate(&mut conn)?;
        let capacity = if options.queue_capacity == 0 {
            DEFAULT_QUEUE_CAPACITY
        } else {
            options.queue_capacity
        };
        let shared = Arc::new(Shared {
            conn: Mutex::new(conn),
            database_path,
            queue: Mutex::new(QueueState {
                items: VecDeque::new(),
                next_id: 0,
                processed_id: 0,
                accepting: true,
                stop: false,
                paused: false,
            }),
            queue_cond: Condvar::new(),
            diagnostics: Mutex::new(DiagnosticsState::default()),
            fault: Mutex::new(FaultState { fail_nth: None }),
            queue_capacity: capacity,
        });
        let writer = if options.manual_writer {
            None
        } else {
            let loop_shared = Arc::clone(&shared);
            let handle = std::thread::Builder::new()
                .name("agos-storage-writer".to_owned())
                .spawn(move || writer_loop(loop_shared))
                .map_err(|error| {
                    StorageError::Sqlite(format!("failed to spawn storage writer: {error}"))
                })?;
            Some(handle)
        };
        Ok(Self {
            shared,
            writer: Mutex::new(writer),
            manual_writer: options.manual_writer,
            queue_capacity: capacity,
        })
    }

    /// Filesystem path of the SQLite database, if opened from a file.
    pub fn database_path(&self) -> Option<&Path> {
        self.shared.database_path.as_deref()
    }

    pub(crate) fn lock_conn(&self) -> Result<MutexGuard<'_, Connection>, StorageError> {
        self.shared
            .conn
            .lock()
            .map_err(|_| StorageError::LockPoisoned)
    }

    /// Return the cloneable synchronous enqueue handle.
    pub fn enqueue_handle(&self) -> StorageEnqueueHandle {
        StorageEnqueueHandle {
            shared: Arc::clone(&self.shared),
        }
    }

    /// Return a cloneable handle for auxiliary storage adapters.
    pub fn handle(&self) -> StorageHandle {
        StorageHandle {
            shared: Arc::clone(&self.shared),
        }
    }

    /// Synchronously enqueue a Thread durable batch (O(1), no SQLite IO).
    pub fn enqueue_thread(&self, batch: ThreadEventBatch) -> Result<EnqueueOutcome, StorageError> {
        self.enqueue_handle().enqueue_thread(batch)
    }

    /// Synchronously enqueue a Bot event batch on the same global FIFO writer.
    pub fn enqueue_bot(&self, batch: BotEventBatch) -> Result<EnqueueOutcome, StorageError> {
        self.enqueue_handle().enqueue_bot(batch)
    }

    /// Pause the background writer thread; enqueue keeps returning immediately.
    pub fn pause_writer(&self) {
        let mut queue = self
            .shared
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        queue.paused = true;
        self.shared.queue_cond.notify_all();
    }

    /// Resume the background writer thread after [`Self::pause_writer`].
    pub fn resume_writer(&self) {
        let mut queue = self
            .shared
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        queue.paused = false;
        self.shared.queue_cond.notify_all();
    }

    /// Whether the background writer is currently paused.
    pub fn writer_paused(&self) -> bool {
        self.shared
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .paused
    }

    /// Process exactly one queued batch synchronously (manual writer mode only).
    pub fn writer_step(&self) -> Result<StepOutcome, StorageError> {
        if !self.manual_writer {
            return Err(StorageError::InvalidEvent(
                "writer_step requires manual_writer=true".to_owned(),
            ));
        }
        let item = {
            let mut queue = self
                .shared
                .queue
                .lock()
                .map_err(|_| StorageError::LockPoisoned)?;
            queue.items.pop_front()
        };
        let Some(item) = item else {
            return Ok(StepOutcome {
                item_id: None,
                outcome: WriteOutcome::Empty,
            });
        };
        let outcome = process_item(&self.shared, item.id, item.payload);
        let mut queue = self
            .shared
            .queue
            .lock()
            .map_err(|_| StorageError::LockPoisoned)?;
        queue.processed_id = item.id;
        self.shared.queue_cond.notify_all();
        Ok(StepOutcome {
            item_id: Some(item.id),
            outcome,
        })
    }

    /// Barrier waiting until every batch enqueued before this call is processed.
    ///
    /// In manual writer mode the caller's thread steps the writer until the
    /// barrier target is reached; in background mode it waits on the writer.
    pub fn flush(&self) -> Result<(), StorageError> {
        let target = {
            let queue = self
                .shared
                .queue
                .lock()
                .map_err(|_| StorageError::LockPoisoned)?;
            queue.next_id
        };
        if self.manual_writer {
            loop {
                let processed = self
                    .shared
                    .queue
                    .lock()
                    .map_err(|_| StorageError::LockPoisoned)?
                    .processed_id;
                if processed >= target {
                    return Ok(());
                }
                let step = self.writer_step()?;
                if step.item_id.is_none() {
                    return Err(StorageError::Sqlite(
                        "writer queue empty before flush barrier target".to_owned(),
                    ));
                }
            }
        } else {
            let mut queue = self
                .shared
                .queue
                .lock()
                .map_err(|_| StorageError::LockPoisoned)?;
            while queue.processed_id < target {
                if queue.paused {
                    return Err(StorageError::WriterPaused);
                }
                queue = self
                    .shared
                    .queue_cond
                    .wait(queue)
                    .map_err(|_| StorageError::LockPoisoned)?;
            }
            Ok(())
        }
    }

    /// Drain all queued batches, stop the writer thread, and close to enqueues.
    pub fn shutdown(&mut self) -> Result<(), StorageError> {
        self.stop_writer(true)
    }

    fn stop_writer(&self, drain: bool) -> Result<(), StorageError> {
        if self.manual_writer {
            let mut queue = self
                .shared
                .queue
                .lock()
                .map_err(|_| StorageError::LockPoisoned)?;
            queue.accepting = false;
            if drain {
                drop(queue);
                let target = {
                    let queue = self
                        .shared
                        .queue
                        .lock()
                        .map_err(|_| StorageError::LockPoisoned)?;
                    queue.next_id
                };
                loop {
                    let processed = self
                        .shared
                        .queue
                        .lock()
                        .map_err(|_| StorageError::LockPoisoned)?
                        .processed_id;
                    if processed >= target {
                        break;
                    }
                    let step = self.writer_step()?;
                    if step.item_id.is_none() {
                        break;
                    }
                }
            } else {
                queue.items.clear();
            }
            return Ok(());
        }
        let target = {
            let mut queue = self
                .shared
                .queue
                .lock()
                .map_err(|_| StorageError::LockPoisoned)?;
            queue.accepting = false;
            queue.paused = false;
            let target = if drain {
                queue.next_id
            } else {
                queue.processed_id
            };
            self.shared.queue_cond.notify_all();
            target
        };
        if drain {
            let mut queue = self
                .shared
                .queue
                .lock()
                .map_err(|_| StorageError::LockPoisoned)?;
            while queue.processed_id < target {
                queue = self
                    .shared
                    .queue_cond
                    .wait(queue)
                    .map_err(|_| StorageError::LockPoisoned)?;
            }
        }
        {
            let mut queue = self
                .shared
                .queue
                .lock()
                .map_err(|_| StorageError::LockPoisoned)?;
            if !drain {
                queue.items.clear();
            }
            queue.stop = true;
            queue.accepting = false;
            self.shared.queue_cond.notify_all();
        }
        let handle = self
            .writer
            .lock()
            .map_err(|_| StorageError::LockPoisoned)?
            .take();
        if let Some(handle) = handle {
            handle
                .join()
                .map_err(|_| StorageError::Sqlite("storage writer thread panicked".to_owned()))?;
        }
        Ok(())
    }

    /// Inject a deterministic write failure for the next batch that reaches commit.
    pub fn inject_write_failure(&self) {
        self.inject_write_failure_nth(1);
    }

    /// Inject a deterministic write failure for the `n`-th batch reaching commit.
    pub fn inject_write_failure_nth(&self, n: u64) {
        let mut fault = self
            .shared
            .fault
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        fault.fail_nth = Some(n.max(1));
    }

    /// Whether a fault injection is still pending.
    pub fn fault_pending(&self) -> bool {
        self.shared
            .fault
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .fail_nth
            .is_some()
    }

    /// Schema version stored in the database.
    pub fn schema_version(&self) -> Result<u32, StorageError> {
        let conn = self.lock_conn()?;
        schema::schema_version(&conn)
    }

    /// Snapshot of degraded sets, counters, and last error.
    pub fn diagnostics(&self) -> DiagnosticsSnapshot {
        let queued_batches = self.shared.queued_len();
        let state = self
            .shared
            .diagnostics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        DiagnosticsSnapshot {
            degraded_threads: state.degraded_threads.keys().cloned().collect(),
            degraded_bots: state.degraded_bots.keys().cloned().collect(),
            failed_batches: state.failed_batches,
            dropped_batches: state.dropped_batches,
            queued_batches,
            queue_capacity: self.queue_capacity,
            processed_batches: state.processed_batches,
            last_error: state.last_error.clone(),
            recent: state.recent.iter().cloned().collect(),
        }
    }

    /// Whether the given Thread entered fail-stop degraded persistence mode.
    pub fn is_thread_degraded(&self, thread_id: &ThreadId) -> bool {
        self.diagnostics().degraded_threads.contains(thread_id)
    }

    /// Whether the given Bot event stream entered fail-stop degraded mode.
    pub fn is_bot_degraded(&self, bot_id: &BotId) -> bool {
        self.diagnostics().degraded_bots.contains(bot_id)
    }

    /// Row counts for every projection table (diagnostic/benchmark helper).
    pub fn counts(&self) -> Result<StorageCounts, StorageError> {
        let conn = self.lock_conn()?;
        Ok(StorageCounts {
            event_log: table_count(&conn, "event_log")?,
            history_segments: table_count(&conn, "history_segments")?,
            forks: table_count(&conn, "forks")?,
            threads: table_count(&conn, "threads")?,
            bots: table_count(&conn, "bots")?,
            messages: table_count(&conn, "messages")?,
            thread_history: table_count(&conn, "thread_history")?,
            inbox_items: table_count(&conn, "inbox_items")?,
            turns: table_count(&conn, "turns")?,
            tool_calls: table_count(&conn, "tool_calls")?,
            background_jobs: table_count(&conn, "background_jobs")?,
            job_wait_consumed: table_count(&conn, "job_wait_consumed")?,
            model_requests: table_count(&conn, "model_requests")?,
            model_responses: table_count(&conn, "model_responses")?,
            checkpoints: table_count(&conn, "checkpoints")?,
            turn_resumes: table_count(&conn, "turn_resumes")?,
            execution_interruptions: table_count(&conn, "execution_interruptions")?,
            wake_signals: table_count(&conn, "wake_signals")?,
        })
    }
}

fn table_count(conn: &Connection, table: &str) -> Result<u64, StorageError> {
    let sql = format!("SELECT COUNT(*) FROM {table}");
    let count: i64 = conn.query_row(&sql, [], |row| row.get(0))?;
    u64::try_from(count).map_err(|_| StorageError::InvalidEvent("negative row count".to_owned()))
}

impl Drop for Storage {
    fn drop(&mut self) {
        let _ = self.stop_writer(!self.manual_writer);
    }
}

impl StorageEnqueueHandle {
    /// Synchronously enqueue a Thread durable batch (O(1), no SQLite IO).
    pub fn enqueue_thread(&self, batch: ThreadEventBatch) -> Result<EnqueueOutcome, StorageError> {
        batch.validate()?;
        if batch.is_pure_volatile() {
            return Err(StorageError::VolatileBatchNotPersisted);
        }
        let thread_id = batch.thread_id.clone();
        let bot_id = batch
            .durable_events()
            .next()
            .map(|event| event.bot_id.clone());
        if !self.shared.is_accepting() {
            return Err(StorageError::Closed);
        }
        if self.shared.is_degraded(Some(&thread_id), None) {
            self.shared.record_drop(
                Some(&thread_id),
                bot_id.as_ref(),
                DiagnosticKind::DegradedDrop,
                "thread persistence is degraded; batch dropped".to_owned(),
            );
            return Ok(EnqueueOutcome::DroppedDegraded);
        }
        {
            let mut queue = self
                .shared
                .queue
                .lock()
                .map_err(|_| StorageError::LockPoisoned)?;
            if !queue.accepting {
                return Err(StorageError::Closed);
            }
            if queue.items.len() >= self.shared.queue_capacity {
                let threshold = queue.next_id;
                drop(queue);
                self.shared.mark_degraded_thread(&thread_id, threshold);
                self.shared.record_drop(
                    Some(&thread_id),
                    bot_id.as_ref(),
                    DiagnosticKind::QueueFull,
                    "writer queue full; batch dropped whole and thread degraded".to_owned(),
                );
                return Ok(EnqueueOutcome::DroppedQueueFull);
            }
            queue.next_id += 1;
            let id = queue.next_id;
            queue.items.push_back(QueuedItem {
                id,
                payload: BatchPayload::Thread(batch),
            });
            self.shared.queue_cond.notify_one();
        }
        Ok(EnqueueOutcome::Accepted)
    }

    /// Synchronously enqueue a Bot event batch on the same global FIFO writer.
    pub fn enqueue_bot(&self, batch: BotEventBatch) -> Result<EnqueueOutcome, StorageError> {
        batch.validate()?;
        let bot_id = batch.bot_id.clone();
        if !self.shared.is_accepting() {
            return Err(StorageError::Closed);
        }
        if self.shared.is_degraded(None, Some(&bot_id)) {
            self.shared.record_drop(
                None,
                Some(&bot_id),
                DiagnosticKind::DegradedDrop,
                "bot event persistence is degraded; batch dropped".to_owned(),
            );
            return Ok(EnqueueOutcome::DroppedDegraded);
        }
        {
            let mut queue = self
                .shared
                .queue
                .lock()
                .map_err(|_| StorageError::LockPoisoned)?;
            if !queue.accepting {
                return Err(StorageError::Closed);
            }
            if queue.items.len() >= self.shared.queue_capacity {
                let threshold = queue.next_id;
                drop(queue);
                self.shared.mark_degraded_bot(&bot_id, threshold);
                self.shared.record_drop(
                    None,
                    Some(&bot_id),
                    DiagnosticKind::QueueFull,
                    "writer queue full; bot batch dropped whole and bot degraded".to_owned(),
                );
                return Ok(EnqueueOutcome::DroppedQueueFull);
            }
            queue.next_id += 1;
            let id = queue.next_id;
            queue.items.push_back(QueuedItem {
                id,
                payload: BatchPayload::Bot(batch),
            });
            self.shared.queue_cond.notify_one();
        }
        Ok(EnqueueOutcome::Accepted)
    }

    /// Snapshot of writer diagnostics.
    pub fn diagnostics(&self) -> DiagnosticsSnapshot {
        let queued_batches = self.shared.queued_len();
        let state = self
            .shared
            .diagnostics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        DiagnosticsSnapshot {
            degraded_threads: state.degraded_threads.keys().cloned().collect(),
            degraded_bots: state.degraded_bots.keys().cloned().collect(),
            failed_batches: state.failed_batches,
            dropped_batches: state.dropped_batches,
            queued_batches,
            queue_capacity: self.shared.queue_capacity,
            processed_batches: state.processed_batches,
            last_error: state.last_error.clone(),
            recent: state.recent.iter().cloned().collect(),
        }
    }
}
