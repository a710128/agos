//! Long-lived accumulation, bounded injection/search, and shard safety valve tests.
//!
//! Spec: docs/architecture/memory-store.md, docs/architecture/memory-retrieval.md
//! Invariants: INV-MEM-8, INV-MEM-10, INV-MEM-17, INV-MEM-18.

use super::test_support::*;
use crate::memory::batch::{Batch, BatchActor, EntryDraft, MemoryOp, mechanical_shard_ops};
use crate::memory::config::MemoryConfig;
use crate::memory::fs as memio;
use crate::memory::journal::{self, journal_rel_path};
use crate::memory::model::{EntryId, EntryOrigin, PagePath};
use crate::memory::render::render_context;
use crate::memory::store::memory_root_for;
use agos_domain::DeterministicIdGenerator;
use std::collections::BTreeSet;
use std::sync::Arc;

fn day_after(start_year: i32, start_month: u32, start_day: u32, offset: u32) -> String {
    // Small deterministic Gregorian date increment for 2027 (non-leap).
    let days_in_month = |year: i32, month: u32| -> u32 {
        match month {
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
            4 | 6 | 9 | 11 => 30,
            2 if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 => 29,
            2 => 28,
            _ => 30,
        }
    };
    let mut year = start_year;
    let mut month = start_month;
    let mut day = start_day + offset;
    loop {
        let dim = days_in_month(year, month);
        if day <= dim {
            break;
        }
        day -= dim;
        month += 1;
        if month > 12 {
            month = 1;
            year += 1;
        }
    }
    format!("{year:04}-{month:02}-{day:02}")
}

#[test]
fn synthetic_365_day_journal_pages_and_bounded_scan_inv_mem_10_18() {
    // INV-MEM-10 / INV-MEM-18: open lists journal dates without parsing journal
    // bodies, does not load archive pages into active view, and search is bounded.
    let fixture = Fixture::new("scale-365");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let store = open_store(&fixture, &bot_id, resolver.clone());
    drop(store);
    let root = memory_root_for(fixture.home.path(), &bot_id);

    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    for offset in 0..365_u32 {
        let date = day_after(2027, 1, 1, offset);
        if offset == 100 {
            // Open must not parse journal contents: a non-UTF8 day body still
            // ends with a newline and is tolerated because only dates are listed.
            memio::abs_write(
                &root.join(journal_rel_path(&date).unwrap()),
                &[0xff, 0xfe, b'\n'],
            );
            continue;
        }
        let mut first = sample_journal(&ids, &date);
        first.summary = format!("day {offset} alpha");
        let mut second = sample_journal(&ids, &date);
        second.summary = format!("day {offset} beta");
        let mut text = first.to_line_string().unwrap();
        text.push_str(&second.to_line_string().unwrap());
        memio::abs_write(
            &root.join(journal_rel_path(&date).unwrap()),
            text.as_bytes(),
        );
    }
    // 100 archive pages are scanned for IDs but not loaded into active pages.
    for offset in 0..100_u32 {
        let date = day_after(2027, 1, 1, offset);
        let id_number = 400 + offset;
        let content = format!(
            "## K-{id_number:04}\nstatus: bogus\ndate: {date}\norigin: collect\nevidence: {msg}\npinned: false\n\nArchive body\n"
        );
        memio::abs_write(
            &root.join(format!("archive/knowledge/{date}.md")),
            content.as_bytes(),
        );
    }

    let store = open_store(&fixture, &bot_id, resolver);
    assert_eq!(
        store.view().pages().len(),
        3,
        "only active root pages loaded"
    );
    assert_eq!(store.view().archive_pages().len(), 100);
    assert!(!store.view().pages().keys().any(|path| path.is_archive()));
    assert_eq!(store.state().next_ids.knowledge, 500);
    assert!(
        !store
            .diagnostics()
            .iter()
            .any(|line| line.contains("journal_torn_truncated"))
    );

    // Bounded streaming journal scan stops once limit+1 matches are found.
    let mut hits = 0usize;
    let mut overflow = false;
    let scan = journal::visit_journal(&root, Some("2027-01-01"), Some("2027-12-31"), |line| {
        if !line.summary.contains("alpha") {
            return true;
        }
        if hits == 3 {
            overflow = true;
            return false;
        }
        hits += 1;
        true
    })
    .expect("scan journal");
    assert_eq!(hits, 3);
    assert!(overflow);
    assert!(scan.stopped_early);
    assert!(
        scan.files_scanned <= 6,
        "scan must stop early, scanned {}",
        scan.files_scanned
    );
    assert!(scan.first_date.as_deref().unwrap() >= "2027-01-01");

    // Render stays bounded even with all 365 journal days present.
    let config = MemoryConfig::default();
    let rendered = render_context(&store.view(), &config, "2027-12-31", None);
    assert!(
        rendered.is_none(),
        "empty pages still render None regardless of journal history"
    );
}

#[test]
fn render_injection_full_with_many_active_entries_inv_mem_18() {
    // INV-MEM-18: current injection has no hard cap and expands every active
    // entry in full without truncation notices.
    let fixture = Fixture::new("scale-render");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let store = open_store(&fixture, &bot_id, resolver.clone());
    drop(store);
    let root = memory_root_for(fixture.home.path(), &bot_id);
    let mut rules = String::from("# Rules\n\n");
    for index in 1..=300_u64 {
        rules.push_str(&format!(
            "## R-{index:04}\nstatus: active\ndate: 2027-01-01\norigin: collect\nevidence: {msg}\npinned: false\n\nSummary rule {index}\nbody\n\n"
        ));
    }
    memio::abs_write(&root.join("rules.md"), rules.as_bytes());
    let store = open_store(&fixture, &bot_id, resolver);
    let view = store.view();
    assert_eq!(
        view.page(&PagePath::parse("rules.md").unwrap())
            .unwrap()
            .entries
            .len(),
        300
    );
    let config = MemoryConfig::default();
    let rendered = render_context(&view, &config, "2027-01-01", None).expect("render");
    let entry_headers = rendered
        .lines()
        .filter(|line| line.starts_with("## R-"))
        .count();
    assert_eq!(entry_headers, 300, "all active entries must be expanded");
    assert!(rendered.contains("## R-0001"));
    assert!(rendered.contains("## R-0200"));
    assert!(rendered.contains("## R-0300"));
    assert!(rendered.contains("Summary rule 300"));
    assert!(rendered.contains("body"));
    assert_eq!(
        rendered
            .lines()
            .filter(|line| line.starts_with("<memory_") && line.ends_with('>'))
            .count(),
        1,
        "only the rules memory section may appear (usage is a static system section)"
    );
    let wrapped = render_context(&view, &config, "2027-01-01", None).expect("render again");
    assert_eq!(rendered, wrapped);
    // Stored entry count is untouched by rendering.
    assert_eq!(
        view.page(&PagePath::parse("rules.md").unwrap())
            .unwrap()
            .entries
            .len(),
        300
    );
    // Retained budget fields have no effect on current rendering.
    let reserved = MemoryConfig {
        inject_max_lines: 5,
        inject_max_line_chars: 5,
        ..MemoryConfig::default()
    };
    let reserved_rendered =
        render_context(&view, &reserved, "2027-01-01", None).expect("reserved render");
    assert_eq!(reserved_rendered, rendered);
}

#[test]
fn mechanical_shard_safety_valve_end_to_end_inv_mem_17_8() {
    // INV-MEM-17 / INV-MEM-8: oversized pages split by complete entries without loss;
    // degraded/frozen pages are never moved.
    let fixture = Fixture::new("scale-shard");
    let bot_id = fixture.bot_id();
    let msg = fixture.msg_id();
    let resolver = Arc::new(FakeResolver::with_user(&[&msg]));
    let mut store = open_store(&fixture, &bot_id, resolver.clone());
    let ops: Vec<MemoryOp> = (1..=8)
        .map(|index| MemoryOp::AddEntry {
            target: PagePath::parse("rules.md").unwrap(),
            draft: EntryDraft::new(
                "2027-01-01",
                EntryOrigin::Collect,
                vec![msg.clone()],
                format!("Rule {index}\nrule body {index}"),
            ),
        })
        .collect();
    store
        .commit(Batch::new(BatchActor::Collector).with_ops(ops))
        .expect("seed rules");
    let before_ids: BTreeSet<EntryId> = store
        .view()
        .page(&PagePath::parse("rules.md").unwrap())
        .unwrap()
        .entries
        .iter()
        .map(|entry| entry.id)
        .collect();
    assert_eq!(before_ids.len(), 8);
    let config = MemoryConfig {
        shard_hard_lines: 12,
        ..MemoryConfig::default()
    };
    let page_path = PagePath::parse("rules.md").unwrap();
    let page = (**store.view().page(&page_path).unwrap()).clone();
    let shard_ops = mechanical_shard_ops(&page_path, &page, &config).expect("shard ops");
    assert!(shard_ops.len() >= 8);
    let report = store
        .commit(Batch::new(BatchActor::Tidy).with_ops(shard_ops))
        .expect("commit shard ops");
    assert!(report.warnings.is_empty(), "{:?}", report.warnings);
    assert_eq!(
        store.view().page(&page_path).unwrap().entries.len(),
        0,
        "all entries moved out of oversized parent"
    );
    let mut after_ids = BTreeSet::new();
    let mut child_pages = 0;
    for (path, page) in store.view().pages() {
        if path.is_shard() {
            child_pages += 1;
            for entry in &page.entries {
                after_ids.insert(entry.id);
            }
        }
    }
    assert!(child_pages >= 2);
    assert_eq!(after_ids, before_ids, "no entry may be lost");
    // Render injects full active entries from every healthy shard page.
    let rendered = render_context(&store.view(), &MemoryConfig::default(), "2027-01-01", None)
        .expect("render sharded");
    assert!(
        rendered.contains("## R-0001 [rules/part-01.md active 2027-01-01 collect pinned=false]")
    );
    assert!(rendered.contains("Rule 1"));
    assert!(rendered.contains("rule body 1"));
    assert!(rendered.contains("Rule 8"));
    assert_eq!(
        rendered
            .lines()
            .filter(|line| line.starts_with("<memory_") && line.ends_with('>'))
            .count(),
        1
    );

    // Frozen and degraded pages are never mechanically moved.
    store
        .commit(
            Batch::new(BatchActor::User).with_ops(vec![MemoryOp::AddEntry {
                target: PagePath::parse("facts.md").unwrap(),
                draft: EntryDraft::new(
                    "2027-01-01",
                    EntryOrigin::User,
                    vec![msg.clone()],
                    "Pinned fact\nbody",
                )
                .pinned(true),
            }]),
        )
        .expect("add protected fact");
    let facts_path = PagePath::parse("facts.md").unwrap();
    let facts_page = (**store.view().page(&facts_path).unwrap()).clone();
    assert!(facts_page.is_frozen());
    let tiny_config = MemoryConfig {
        shard_hard_bytes: 1,
        shard_hard_lines: 1,
        ..MemoryConfig::default()
    };
    assert!(mechanical_shard_ops(&facts_path, &facts_page, &tiny_config).is_none());
    drop(store);

    let root = memory_root_for(fixture.home.path(), &bot_id);
    memio::abs_write(
        &root.join("knowledge.md"),
        format!(
            "## K-0001\nstatus: bogus\ndate: 2027-01-01\norigin: collect\nevidence: {msg}\npinned: false\n\nBroken\n"
        )
        .as_bytes(),
    );
    let mut store = open_store(&fixture, &bot_id, resolver);
    let knowledge_path = PagePath::parse("knowledge.md").unwrap();
    let knowledge_page = (**store.view().page(&knowledge_path).unwrap()).clone();
    assert!(knowledge_page.degraded);
    let ops = vec![MemoryOp::MoveEntry {
        id: EntryId::parse("F-0001").unwrap(),
        target: PagePath::parse("facts/moved.md").unwrap(),
    }];
    let report = store
        .commit(Batch::new(BatchActor::Tidy).with_ops(ops))
        .expect("tidy frozen skip");
    assert!(
        report
            .warnings
            .iter()
            .any(|line| line.contains("frozen_skip"))
    );
}
