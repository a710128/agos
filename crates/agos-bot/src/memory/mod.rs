//! File-backed Bot memory: four stores, entry schema, journal, internal state,
//! derived index, single-writer atomic writes, recovery, and read-only tools.
//!
//! Spec: docs/architecture/memory-store.md, docs/architecture/memory-retrieval.md
//!
//! P1 implements the storage foundation and constructible read-only tool
//! handler/`ToolHook` adapter. P2/P3/P4 add prompt assets, timely write and
//! context injection hooks, kernel wiring, tidy tasks, and bench `real`.

mod atomic;
pub mod config;
pub mod entry;
pub mod error;
pub mod index;
pub mod journal;
pub mod paths;
pub mod state;
pub mod store;
pub mod tools;

use agos_domain::{Bot, BotStatus};

pub use config::{
    MemoryConfig, MemoryConfigError, TidyMemoryConfig, TimeOfDay, TimelyMemoryConfig,
};
pub use entry::{
    ENTRY_SCHEMA_VERSION, EntryId, MemoryEntry, MemoryOrigin, MemoryScope, MemoryStatus, NewEntry,
    parse_entries_file, parse_entry_locator, serialize_entries_file, validate_evidence_ref,
};
pub use error::{MemoryError, MemoryResult};
pub use index::{
    DerivedIndex, EntryIndexRecord, IndexManifest, JournalIndexMeta, JournalIndexRecord,
    JournalKeyRecord,
};
pub use journal::{
    JOURNAL_SCHEMA_VERSION, JournalAppend, JournalHit, JournalQuery, JournalRecord,
    JournalRecordView,
};
pub use paths::{MemoryCategory, MemoryPath};
pub use state::{
    IdCounters, JournalState, MemoryState, PendingTask, STATE_SCHEMA_VERSION, TidyState,
};
pub use store::{
    EntryDetail, EntryListQuery, EntrySearchQuery, EntrySummary, IndexSummary, LogicalFileSummary,
    MemoryDiagnostic, MemoryStore,
};
pub use tools::{
    MEMORY_TOOL_NAMES, MemoryToolHandler, MemoryToolHook, TOOL_MEMORY_JOURNAL_READ,
    TOOL_MEMORY_JOURNAL_SEARCH, TOOL_MEMORY_LIST, TOOL_MEMORY_READ, TOOL_MEMORY_SEARCH,
    is_memory_tool, memory_tool_specs,
};

/// Lifecycle-only namespace gate: deleted Bots have no accessible memory
/// namespace. All store and tool entry points additionally check caller Bot
/// identity and status (INV-MEM-1).
pub fn namespace_accessible(bot: &Bot) -> bool {
    bot.status() == BotStatus::Active
}
