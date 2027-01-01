//! Orchestration state records and small deterministic time helpers.
//!
//! Spec: docs/architecture/memory-retrieval.md

use crate::memory::state::{PendingManifest, TidyPhase, TidyRun, TidyUnit};
use agos_domain::{
    BotId, GateId, Message, RootTurnKey, TaskTag, ThreadId, TurnId, TurnOutcome, TurnSettled,
};
use agos_thread::TimerKey;

/// Busy accounting slot for one in-flight unit of work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BusySlot {
    /// Waiting before a task thread is active (spawn, persist, backoff).
    Pending,
    /// Task thread or finalization work is active.
    Active,
}

/// Lifecycle stage of one retrieval attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RecallStage {
    /// Async spawn has been queued.
    PendingSpawn,
    /// Task thread exists and is running.
    Active {
        /// Retrieval task thread identifier.
        task_thread: ThreadId,
    },
    /// Context/result cleanup is finishing.
    Retiring,
}

/// One in-flight turn-start retrieval attempt tracked per root turn.
#[derive(Debug, Clone)]
pub(crate) struct RecallAttempt {
    /// Gate identifier returned to the source thread.
    pub gate_id: GateId,
    /// Source root turn key.
    pub root: RootTurnKey,
    /// Owning Bot.
    pub bot_id: BotId,
    /// Trigger batch messages copied from the gate context.
    pub trigger_messages: Vec<Message>,
    /// Current stage.
    pub stage: RecallStage,
    /// Busy slot for accounting.
    pub busy: BusySlot,
    /// Timeout callback key, when scheduled.
    pub timer: Option<TimerKey>,
    /// Whether timeout already fired.
    pub timed_out: bool,
}

/// Stage of one collector job in the per-Bot serial queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum JobStage {
    /// Ready to build manifest, persist pending, and dispatch.
    Queued,
    /// Waiting for an injected timer before the next dispatch.
    Backoff {
        /// Due timestamp in milliseconds.
        retry_at_ms: u64,
        /// Scheduled callback key.
        timer: Option<TimerKey>,
    },
    /// Collector task thread is active or applying a correction.
    AwaitingTask {
        /// Collector task thread identifier.
        task_thread: ThreadId,
    },
    /// Task settled; result awaits parse/validation/commit in the worker.
    ResultReady {
        /// Settled result of the collector task turn.
        collected: Box<TurnSettled>,
        /// Collector task thread identifier.
        task_thread: ThreadId,
    },
}

/// One collector job with durable manifest and retry metadata.
#[derive(Debug, Clone)]
pub(crate) struct CollectorJob {
    /// Monotonic job identifier.
    pub id: u64,
    /// Completion/recovery order used for same-Thread ordering.
    pub order: u64,
    /// Owning Bot.
    pub bot_id: BotId,
    /// Source Thread.
    pub thread_id: ThreadId,
    /// Source root turn key.
    pub root: RootTurnKey,
    /// Original settled turn, when created from a live lifecycle event.
    pub settled: Option<TurnSettled>,
    /// Full pending manifest once history roles are resolved.
    pub manifest: Option<PendingManifest>,
    /// Derived/persisted terminal outcome.
    pub outcome: Option<TurnOutcome>,
    /// Root turn journal date.
    pub date: String,
    /// Number of model dispatches used.
    pub attempts: u32,
    /// Number of in-thread correction retries used.
    pub corrections: u32,
    /// Number of persistence/spawn/task failures used for re-dispatch.
    pub failures: u32,
    /// Current job stage.
    pub stage: JobStage,
    /// Current collector task thread, if any.
    pub task_thread: Option<ThreadId>,
    /// Busy slot accounting.
    pub busy: BusySlot,
    /// Whether the manifest is known to be in `state.json` pending.
    pub persisted: bool,
}

/// One parked collector job kept for diagnostics (never blocks idle).
#[derive(Debug, Clone)]
pub(crate) struct ParkedJob {
    /// Owning Bot.
    pub bot_id: BotId,
    /// Source root turn key.
    pub root: RootTurnKey,
    /// Last known manifest, when persisted.
    pub manifest: Option<PendingManifest>,
    /// Diagnostic reason the job was parked.
    pub diagnostic: String,
}

/// Stage of one tidy run/job tracked per Bot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TidyStage {
    /// Ready to load/create the run, fold safety shards, pick the next unit, or finalize.
    Ready,
    /// One unit task thread is active or applying a correction.
    AwaitingTask {
        /// Tidy task thread identifier.
        task_thread: ThreadId,
    },
    /// Task settled; result awaits parse/validation/commit in the worker.
    ResultReady {
        /// Settled result of the tidy task turn.
        settled: Box<TurnSettled>,
        /// Tidy task thread identifier.
        task_thread: ThreadId,
    },
    /// Waiting for an injected timer before the next unit dispatch attempt.
    Backoff {
        /// Due timestamp in milliseconds.
        retry_at_ms: u64,
        /// Scheduled callback key.
        timer: Option<TimerKey>,
    },
}

/// One in-flight tidy run with durable position and retry metadata.
#[derive(Debug, Clone)]
pub(crate) struct TidyJob {
    /// Monotonic job identifier.
    pub id: u64,
    /// Owning Bot.
    pub bot_id: BotId,
    /// Current stage.
    pub stage: TidyStage,
    /// Busy slot accounting.
    pub busy: BusySlot,
    /// In-thread correction retries used for the current unit task.
    pub corrections: u32,
    /// Persistence/spawn/task failures used for re-dispatch.
    pub failures: u32,
    /// Current tidy task thread, if any.
    pub task_thread: Option<ThreadId>,
    /// In-memory run position (persisted with each committed unit).
    pub run: Option<TidyRun>,
    /// Unit currently executing in a task thread.
    pub active_phase: Option<TidyPhase>,
    /// Unit currently executing in a task thread.
    pub active_unit: Option<TidyUnit>,
    /// Unit sequence number of the active unit.
    pub active_unit_seq: u64,
    /// Page paths visible when this job started/resumed (excludes pages newly
    /// created by the run's own commits).
    pub page_snapshot: Option<Vec<crate::memory::model::PagePath>>,
}

/// One parked tidy run kept for diagnostics (never blocks Idle).
#[derive(Debug, Clone)]
pub(crate) struct ParkedTidy {
    /// Owning Bot.
    pub bot_id: BotId,
    /// Target date that parked.
    pub target_date: String,
    /// Local date on which the run parked (blocks same-day retry).
    pub parked_on: String,
    /// Diagnostic reason the run was parked.
    pub diagnostic: String,
}

/// Task tag for internal tidy tasks.
pub const TIDY_TASK_TAG: &str = "internal/tidy";
/// Stable marker for tidy task instructions.
pub const TIDY_MARKER: &str = "<agos_memory_tidy>";

/// Whether a task tag marks one of the subsystem's internal tags.
pub(crate) fn is_internal_tag(tag: Option<&TaskTag>) -> bool {
    tag.is_some()
}

/// Convert Unix milliseconds to a UTC `YYYY-MM-DD` date string.
pub(crate) fn civil_date_from_unix_ms(ms: u64) -> String {
    let days = (ms / 86_400_000) as i64;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    let year = y + i64::from(m <= 2);
    format!("{year:04}-{m:02}-{d:02}")
}

/// Whether a root turn date is strictly before yesterday for tidy catch-up.
pub(crate) fn watermark_before(watermark: Option<&str>, yesterday: &str) -> bool {
    match watermark {
        Some(value) => value < yesterday,
        None => true,
    }
}

/// Small helper for tests to map a root turn key into a stable diagnostic token.
pub(crate) fn root_token(root: &RootTurnKey) -> String {
    format!(
        "{}:{}",
        root.thread_id.as_str(),
        root.trigger_message_id.as_str()
    )
}

/// Helper to build a synthetic inbox dedup token for one task instruction.
pub(crate) fn task_dedup(prefix: &str, turn: &TurnId) -> String {
    format!("{prefix}:{}", turn.as_str())
}
