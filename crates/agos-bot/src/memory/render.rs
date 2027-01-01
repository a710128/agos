//! Single memory context renderer and `RecallResult` types.
//!
//! Spec: docs/architecture/memory-retrieval.md

use crate::memory::config::MemoryConfig;
use crate::memory::journal;
use crate::memory::model::{Entry, EntryId, EntryKind, EntryStatus, PagePath};
use crate::memory::prompts::USAGE_PROMPT;
use crate::memory::store::MemoryView;
use agos_domain::{Provenance, RootTurnKey, TurnId};
use agos_model::{MEMORY_CONTEXT_MARKER, StableMarker, TailBlock};

/// One recalled memory reference with a short reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecallItem {
    /// Entry identifier string (for example `R-0001`).
    pub ref_id: String,
    /// Short reason the entry is relevant (cleaned before rendering).
    pub why: String,
}

impl RecallItem {
    /// Construct one recalled item.
    pub fn new(ref_id: impl Into<String>, why: impl Into<String>) -> Self {
        Self {
            ref_id: ref_id.into(),
            why: why.into(),
        }
    }
}

/// Cached recall result for one root turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecallResult {
    /// Root turn key this recall result belongs to.
    pub root_key: RootTurnKey,
    /// Relevant memory items in deterministic order.
    pub relevant: Vec<RecallItem>,
}

impl RecallResult {
    /// Construct a recall result for a root turn.
    pub fn new(root_key: RootTurnKey, relevant: Vec<RecallItem>) -> Self {
        Self { root_key, relevant }
    }
}

#[derive(Default)]
struct Omitted {
    rules: usize,
    recalled: usize,
    index: usize,
}

struct Budget<'a> {
    max_lines: usize,
    max_chars: usize,
    used: usize,
    omitted: Omitted,
    _config: &'a MemoryConfig,
}

impl Budget<'_> {
    fn try_push(&mut self, lines: &mut Vec<String>, line: String, section: Section) -> bool {
        if line.chars().count() > self.max_chars {
            self.omitted.add(section, 1);
            return false;
        }
        if self.used >= self.max_lines {
            self.omitted.add(section, 1);
            return false;
        }
        self.used += 1;
        lines.push(line);
        true
    }
}

#[derive(Clone, Copy)]
enum Section {
    Rules,
    Recalled,
    Index,
}

impl Omitted {
    fn add(&mut self, section: Section, count: usize) {
        match section {
            Section::Rules => self.rules += count,
            Section::Recalled => self.recalled += count,
            Section::Index => self.index += count,
        }
    }

    fn total(&self) -> usize {
        self.rules + self.recalled + self.index
    }
}

fn single_line(text: &str) -> String {
    let cleaned: String = text
        .chars()
        .map(|ch| match ch {
            '\n' | '\r' | '\t' => ' ',
            other if other.is_control() => ' ',
            other => other,
        })
        .collect();
    cleaned.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn active_entries(page: &crate::memory::model::Page) -> Vec<&Entry> {
    if page.degraded {
        return Vec::new();
    }
    page.entries
        .iter()
        .filter(|entry| entry.status == EntryStatus::Active)
        .collect()
}

fn shard_paths(view: &MemoryView, kind: EntryKind) -> Vec<PagePath> {
    view.pages()
        .keys()
        .filter(|path| path.is_shard() && path.kind() == kind)
        .cloned()
        .collect()
}

fn has_any_active_entry(view: &MemoryView) -> bool {
    view.healthy_pages().any(|page| {
        page.entries
            .iter()
            .any(|entry| entry.status == EntryStatus::Active)
    })
}

fn sharded_present(view: &MemoryView) -> bool {
    EntryKind::all()
        .into_iter()
        .any(|kind| !shard_paths(view, kind).is_empty())
}

/// Render the single trailing memory context block content.
///
/// Returns `None` when the store is unavailable or memory is empty. The
/// returned string is wrapped in `<agos_memory_context>` tags and contains
/// deterministic section tags; it never writes canonical history.
pub fn render_context(
    view: &MemoryView,
    config: &MemoryConfig,
    _today: &str,
    recall: Option<&RecallResult>,
) -> Option<String> {
    if !view.is_available() {
        return None;
    }
    if !has_any_active_entry(view) && !sharded_present(view) {
        return None;
    }

    let mut budget = Budget {
        max_lines: config.inject_max_lines,
        max_chars: config.inject_max_line_chars,
        used: 0,
        omitted: Omitted::default(),
        _config: config,
    };
    let mut rules_lines: Vec<String> = Vec::new();
    let mut recalled_lines: Vec<String> = Vec::new();
    let mut index_lines: Vec<String> = Vec::new();

    // Rules section: unsharded lists each active rule on one complete line;
    // sharded lists root header, generated page directory, and read guidance.
    render_kind_section(
        view,
        EntryKind::Rules,
        &mut budget,
        &mut rules_lines,
        Section::Rules,
        true,
    );
    if !shard_paths(view, EntryKind::Rules).is_empty()
        && !rules_lines.is_empty()
        && !rules_lines.iter().any(|line| line.contains("memory_read"))
    {
        rules_lines.push(read_guidance_line());
    }

    // Recalled section (dynamic; omitted entirely when it has no lines).
    if let Some(recall) = recall {
        let mut seen = std::collections::BTreeSet::new();
        for item in &recall.relevant {
            let (ref_label, summary) = if let Some(id) = EntryId::parse(&item.ref_id) {
                if !seen.insert(item.ref_id.clone()) {
                    continue;
                }
                let Some((_page, entry)) = view.entry(id) else {
                    continue;
                };
                if entry.status != EntryStatus::Active {
                    continue;
                }
                (id.to_string(), entry.summary().to_owned())
            } else if let Some((date, turn)) = parse_journal_ref(&item.ref_id) {
                if !seen.insert(item.ref_id.clone()) {
                    continue;
                }
                let Some(summary) = journal_ref_summary_for(view, date, &turn) else {
                    continue;
                };
                (item.ref_id.clone(), summary)
            } else {
                continue;
            };
            let why = single_line(&item.why);
            let line = if why.is_empty() {
                format!("- [{ref_label}] {summary}")
            } else {
                format!("- [{ref_label}] {summary} — {why}")
            };
            budget.try_push(&mut recalled_lines, line, Section::Recalled);
        }
    }

    // Facts/knowledge index (newest -> oldest).
    for kind in [EntryKind::Facts, EntryKind::Knowledge] {
        render_kind_section(
            view,
            kind,
            &mut budget,
            &mut index_lines,
            Section::Index,
            false,
        );
        if !shard_paths(view, kind).is_empty()
            && !index_lines.is_empty()
            && !index_lines.iter().any(|line| line.contains("memory_read"))
        {
            index_lines.push(read_guidance_line());
        }
    }

    let mut sections: Vec<(String, String, Vec<String>)> = Vec::new();
    sections.push((
        "memory_usage".to_owned(),
        "memory_usage".to_owned(),
        USAGE_PROMPT.lines().map(str::to_owned).collect::<Vec<_>>(),
    ));
    if !rules_lines.is_empty() {
        sections.push((
            "memory_rules".to_owned(),
            "memory_rules".to_owned(),
            rules_lines,
        ));
    }
    if !recalled_lines.is_empty() {
        sections.push((
            "agos_recalled_memories".to_owned(),
            "agos_recalled_memories".to_owned(),
            recalled_lines,
        ));
    }
    if !index_lines.is_empty() {
        sections.push((
            "memory_index".to_owned(),
            "memory_index".to_owned(),
            index_lines,
        ));
    }
    if budget.omitted.total() > 0 {
        let mut lines = Vec::new();
        if budget.omitted.rules > 0 {
            lines.push(format!("rules: {} omitted", budget.omitted.rules));
        }
        if budget.omitted.recalled > 0 {
            lines.push(format!("recalled: {} omitted", budget.omitted.recalled));
        }
        if budget.omitted.index > 0 {
            lines.push(format!("index: {} omitted", budget.omitted.index));
        }
        lines.push(read_guidance_line());
        sections.push((
            "memory_omission".to_owned(),
            "memory_omission".to_owned(),
            lines,
        ));
    }

    let mut out = String::new();
    out.push_str(MEMORY_CONTEXT_MARKER);
    out.push('\n');
    for (tag, _name, lines) in sections {
        if lines.is_empty() {
            continue;
        }
        out.push('<');
        out.push_str(&tag);
        out.push_str(">\n");
        for line in lines {
            out.push_str(&line);
            out.push('\n');
        }
        out.push_str("</");
        out.push_str(&tag);
        out.push_str(">\n");
    }
    out.push_str("</agos_memory_context>\n");
    Some(out)
}

fn read_guidance_line() -> String {
    "Use memory_read with ref page:<logical-page> or memory_search to inspect memory.".to_owned()
}

fn render_kind_section(
    view: &MemoryView,
    kind: EntryKind,
    budget: &mut Budget<'_>,
    out: &mut Vec<String>,
    section: Section,
    rules_style: bool,
) {
    let shards = shard_paths(view, kind);
    if !shards.is_empty() {
        if let Some(root) = view.page(&root_page_path(kind))
            && !root.degraded
        {
            for line in root.header.lines() {
                if line.trim().is_empty() {
                    continue;
                }
                budget.try_push(out, format!("header: {line}"), section);
            }
        }
        for shard in &shards {
            let count = view
                .page(shard)
                .map(|page| active_entries(page).len())
                .unwrap_or(0);
            budget.try_push(
                out,
                format!("- page:{} ({count} entries)", shard.as_str()),
                section,
            );
        }
        return;
    }
    let Some(page) = view.page(&root_page_path(kind)) else {
        return;
    };
    let mut entries = active_entries(page);
    if !rules_style {
        entries.sort_by(|left, right| {
            right
                .date
                .cmp(&left.date)
                .then_with(|| right.id.number.cmp(&left.id.number))
        });
    }
    for entry in entries {
        let line = if rules_style {
            format!("- [{}] {}", entry.id, entry.summary())
        } else {
            format!("- [{}] {} {}", entry.id, entry.date, entry.summary())
        };
        budget.try_push(out, line, section);
    }
}

fn root_page_path(kind: EntryKind) -> PagePath {
    PagePath::parse(&format!("{}.md", kind.dir_name())).expect("static root path")
}

/// Whether a view carries any injectable active content or shard directory.
pub fn has_injectable_content(view: &MemoryView) -> bool {
    view.is_available() && (has_any_active_entry(view) || sharded_present(view))
}

/// Parse a logical journal reference `journal:<YYYY-MM-DD>:<turn_id>`.
pub fn parse_journal_ref(ref_id: &str) -> Option<(&str, TurnId)> {
    let rest = ref_id.strip_prefix("journal:")?;
    let (date, turn_text) = rest.split_once(':')?;
    if !crate::memory::model::is_valid_date(date) {
        return None;
    }
    let turn = TurnId::parse(turn_text).ok()?;
    Some((date, turn))
}

fn journal_ref_summary_for(view: &MemoryView, date: &str, turn: &TurnId) -> Option<String> {
    let root = view.memory_root()?;
    let mut found = None;
    journal::visit_journal(root, Some(date), Some(date), |line| {
        if &line.root_turn_id == turn || line.turn_ids.iter().any(|id| id == turn) {
            found = Some(single_line(&line.summary));
            false
        } else {
            true
        }
    })
    .ok()?;
    found
}

/// Authoritative summary for a journal reference using the view root.
pub fn journal_ref_summary(view: &MemoryView, ref_id: &str) -> Option<String> {
    let (date, turn) = parse_journal_ref(ref_id)?;
    journal_ref_summary_for(view, date, &turn)
}

/// Validate one recall reference against the current authoritative snapshot.
pub fn recall_ref_is_valid(view: &MemoryView, ref_id: &str) -> bool {
    if let Some(id) = EntryId::parse(ref_id) {
        return view
            .entry(id)
            .is_some_and(|(_, entry)| entry.status == EntryStatus::Active);
    }
    if let Some((date, turn)) = parse_journal_ref(ref_id) {
        return journal_ref_summary_for(view, date, &turn).is_some();
    }
    false
}

/// Render the static memory index/usage sections without the outer context marker.
pub fn render_static_index(
    view: &MemoryView,
    config: &MemoryConfig,
    today: &str,
) -> Option<String> {
    let text = render_context(view, config, today, None)?;
    let mut body = text
        .strip_prefix(MEMORY_CONTEXT_MARKER)
        .unwrap_or(&text)
        .trim_start_matches('\n');
    if let Some(stripped) = body.strip_suffix("</agos_memory_context>\n") {
        body = stripped;
    } else if let Some(stripped) = body.strip_suffix("</agos_memory_context>") {
        body = stripped;
    }
    Some(body.trim_end().to_owned())
}

/// Assemble the single trailing Context tail block for one model request.
pub fn render_memory_tail_block(
    view: &MemoryView,
    config: &MemoryConfig,
    today: &str,
    recall: Option<&RecallResult>,
) -> Option<TailBlock> {
    let content = render_context(view, config, today, recall)?;
    Some(TailBlock::context(
        Provenance::Memory,
        StableMarker::new(MEMORY_CONTEXT_MARKER),
        content,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::batch::{
        Batch, BatchActor, EntryDraft, EvidenceResolver, EvidenceSource, MemoryOp,
    };
    use crate::memory::fs as memio;
    use crate::memory::model::EntryOrigin;
    use crate::memory::state::MEMORY_SCHEMA_VERSION;
    use crate::memory::store::BotStore;
    use agos_domain::{BotId, DeterministicIdGenerator, IdGenerator, RootTurnKey, ThreadId};
    use std::sync::Arc;

    struct AcceptAll;
    impl EvidenceResolver for AcceptAll {
        fn resolve(&self, _bot_id: &BotId, _evidence: &str) -> EvidenceSource {
            EvidenceSource::UserOrClient
        }
    }

    #[test]
    fn render_respects_budget_order_and_omission_counts() {
        // INV-MEM-18: bounded injection, deterministic ordering, exact omission counts.
        let home = memio::TempHome::new("render-budget");
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let bot_id = ids.next_bot_id();
        let msg = ids.next_message_id().to_string();
        let mut store = BotStore::open(home.path(), &bot_id, Arc::new(AcceptAll)).expect("open");
        let mut ops = Vec::new();
        let path = PagePath::parse("rules.md").unwrap();
        for index in 1..=5 {
            ops.push(MemoryOp::AddEntry {
                target: path.clone(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::Collect,
                    vec![msg.clone()],
                    format!("Rule summary {index}\nbody {index}"),
                ),
            });
        }
        store
            .commit(
                Batch::new(BatchActor::Collector)
                    .with_ops(ops)
                    .with_journal(sample_journal(&ids)),
            )
            .expect("commit");
        let view = store.view();
        let config = MemoryConfig {
            inject_max_lines: 2,
            ..MemoryConfig::default()
        };
        let first = render_context(&view, &config, "2027-01-01", None).expect("render");
        let second = render_context(&view, &config, "2027-01-01", None).expect("render");
        assert_eq!(first, second, "render must be deterministic");
        assert!(first.contains("<agos_memory_context>"));
        assert!(first.contains("[R-0001]"));
        assert!(first.contains("[R-0002]"));
        assert!(!first.contains("[R-0003]"));
        assert!(first.contains("rules: 3 omitted"));
        assert!(!first.contains("<agos_recalled_memories>"));
        // Render does not mutate canonical files and the store lock stays held.
        let reload = BotStore::open_at(
            crate::memory::store::memory_root_for(home.path(), &bot_id),
            bot_id.clone(),
            Arc::new(AcceptAll),
        );
        assert!(reload.is_err(), "lock must still be held by the open store");
    }

    #[test]
    fn render_omits_overlong_line_entirely_and_filters_invalid_recall() {
        // INV-MEM-18: overlong lines are omitted whole, never truncated in storage.
        let home = memio::TempHome::new("render-overlong");
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let bot_id = ids.next_bot_id();
        let msg = ids.next_message_id().to_string();
        let mut store = BotStore::open(home.path(), &bot_id, Arc::new(AcceptAll)).expect("open");
        let long_summary = "x".repeat(80);
        store
            .commit(
                Batch::new(BatchActor::Collector).with_ops(vec![MemoryOp::AddEntry {
                    target: PagePath::parse("facts.md").unwrap(),
                    draft: EntryDraft::new(
                        "2027-01-01",
                        EntryOrigin::Collect,
                        vec![msg.clone()],
                        format!("{long_summary}\nbody"),
                    ),
                }]),
            )
            .expect("commit");
        let view = store.view();
        let config = MemoryConfig {
            inject_max_line_chars: 40,
            ..MemoryConfig::default()
        };
        let rendered = render_context(&view, &config, "2027-01-01", None).expect("render");
        assert!(!rendered.contains(&long_summary));
        assert!(rendered.contains("index: 1 omitted"));
        // Stored summary was not truncated.
        assert_eq!(
            view.entry(EntryId::parse("F-0001").unwrap())
                .unwrap()
                .1
                .summary(),
            long_summary
        );

        let thread_id = ThreadId::parse(ids.next_thread_id().as_str()).unwrap();
        let recall = RecallResult::new(
            RootTurnKey {
                thread_id,
                trigger_message_id: ids.next_message_id(),
            },
            vec![RecallItem::new("F-0001", "long")],
        );
        let with_recall =
            render_context(&view, &MemoryConfig::default(), "2027-01-01", Some(&recall))
                .expect("render");
        assert!(with_recall.contains("<agos_recalled_memories>"));
        assert!(with_recall.contains("long"));
    }

    fn sample_journal(ids: &DeterministicIdGenerator) -> crate::memory::journal::JournalLine {
        crate::memory::journal::JournalLine {
            schema_version: MEMORY_SCHEMA_VERSION,
            date: "2027-01-01".to_owned(),
            ts_ms: 1_700_000_000_000,
            thread_id: ids.next_thread_id(),
            root_turn_id: ids.next_turn_id(),
            turn_ids: vec![ids.next_turn_id()],
            outcome: agos_domain::TurnOutcome::Completed,
            trigger_message_id: ids.next_message_id(),
            reply_message_id: None,
            message_ids: vec![ids.next_message_id()],
            tool_call_ids: Vec::new(),
            summary: "summary".to_owned(),
            evidence: vec![ids.next_message_id().to_string()],
            prompt_version: "collect@1".to_owned(),
        }
    }
}
