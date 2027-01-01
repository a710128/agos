#![allow(dead_code)]

//! Deterministic temporary-home fixtures for memory tests (never touches the
//! real user profile or repository directory).

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use agos_bot::memory::{
    EntryId, JournalRecord, MemoryCategory, MemoryConfig, MemoryEntry, MemoryOrigin, MemoryScope,
    MemoryStatus, MemoryStore, NewEntry,
};
use agos_domain::{Bot, BotId, Timestamp};

static HOME_COUNTER: AtomicU64 = AtomicU64::new(0);

pub struct TempHome {
    path: PathBuf,
}

impl TempHome {
    pub fn new() -> Self {
        let serial = HOME_COUNTER.fetch_add(1, Ordering::SeqCst);
        let path =
            std::env::temp_dir().join(format!("agos-m3p1-memory-{}-{serial}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp home");
        Self { path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempHome {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

pub fn bot_id(n: u32) -> BotId {
    BotId::parse(format!("bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a{n:02x}")).expect("valid bot id")
}

pub fn bot(n: u32) -> Bot {
    Bot::new(
        bot_id(n),
        Some(format!("bot-{n}")),
        Timestamp::from_unix_millis(1),
    )
}

pub fn deleted_bot(n: u32) -> Bot {
    Bot::from_parts(
        bot_id(n),
        Some(format!("bot-{n}")),
        128,
        agos_domain::BotStatus::Deleted,
        Timestamp::from_unix_millis(1),
    )
}

pub fn config() -> MemoryConfig {
    MemoryConfig::default()
}

pub fn open_memory(home: &TempHome, bot: &Bot) -> MemoryStore {
    MemoryStore::open(home.path(), bot, config()).expect("open memory store")
}

pub fn open_store(home: &TempHome, bot: &Bot, config: MemoryConfig) -> MemoryStore {
    MemoryStore::open(home.path(), bot, config).expect("open memory store")
}

pub fn memory_dir(home: &TempHome, bot: &Bot) -> PathBuf {
    home.path()
        .join("bots")
        .join(bot.id().as_str())
        .join("memory")
}

pub fn draft(category: MemoryCategory, body: impl Into<String>) -> NewEntry {
    NewEntry::new(category, "2027-01-01", body)
        .with_src(vec!["thread:thr_1/turn:turn_1".to_owned()])
        .with_confirmed(vec!["user:msg_1".to_owned()])
}

pub fn sample_entry(id: &str, category: MemoryCategory, body: impl Into<String>) -> MemoryEntry {
    let entry = MemoryEntry {
        id: EntryId::parse(id).expect("entry id"),
        date: "2027-01-01".to_owned(),
        status: MemoryStatus::Active,
        scope: MemoryScope::Global,
        origin: MemoryOrigin::Extract,
        src: vec!["thread:thr_1/turn:turn_1".to_owned()],
        confirmed: vec!["user:msg_1".to_owned()],
        replaces: None,
        supersedes: None,
        by: None,
        tags: Vec::new(),
        expires: None,
        pinned: false,
        user: false,
        title: String::new(),
        body: body.into(),
    };
    let _ = category;
    entry
}

pub fn journal_record(
    id: &str,
    date: &str,
    thread_id: &str,
    turn_id: &str,
    summary: &str,
) -> JournalRecord {
    let mut record = JournalRecord::turn_summary(
        id,
        date,
        1_767_225_600_000,
        thread_id,
        turn_id,
        summary,
        "success",
    );
    record.message_ids = vec!["msg_1".to_owned()];
    record.source_refs = vec![format!("thread:{thread_id}/turn:{turn_id}")];
    record.confirmation = vec!["user:msg_1".to_owned()];
    record.candidate_types = vec!["rules".to_owned()];
    record.prompt_version = Some("v1".to_owned());
    record.extractor_version = Some("e1".to_owned());
    record
}

pub fn file_names_recursive(root: &Path) -> Vec<String> {
    let mut names = Vec::new();
    fn visit(root: &Path, current: &Path, names: &mut Vec<String>) {
        let Ok(entries) = fs::read_dir(current) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                visit(root, &path, names);
            } else if let Ok(relative) = path.strip_prefix(root) {
                names.push(relative.to_string_lossy().into_owned());
            }
        }
    }
    visit(root, root, &mut names);
    names.sort();
    names
}

pub fn read_text(path: &Path) -> String {
    fs::read_to_string(path).expect("read text file")
}

pub fn temp_files(root: &Path) -> Vec<String> {
    file_names_recursive(root)
        .into_iter()
        .filter(|name| name.contains(".agos-tmp-"))
        .collect()
}

pub fn arc_store(home: &TempHome, bot: &Bot) -> Arc<MemoryStore> {
    Arc::new(open_memory(home, bot))
}
