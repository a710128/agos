//! Deterministic fixtures shared by agos-bot integration tests.
//!
//! Spec: docs/architecture/testing.md

#![allow(dead_code)]

use agos_bot::{BotDirectory, BotRecord, ThreadMeta};
use agos_domain::{BotId, DeterministicIdGenerator, IdGenerator, ThreadId};

pub struct Ids {
    generator: DeterministicIdGenerator,
}

impl Ids {
    pub fn new() -> Self {
        Self {
            generator: DeterministicIdGenerator::new(1_700_000_000_000),
        }
    }

    pub fn bot(&self) -> BotId {
        self.generator.next_bot_id()
    }

    pub fn thread(&self) -> ThreadId {
        self.generator.next_thread_id()
    }
}

pub fn register_active_bot(directory: &mut BotDirectory, bot_id: BotId) {
    directory
        .register_bot(BotRecord::new(bot_id))
        .expect("bot registration");
}

pub fn root(directory: &mut BotDirectory, bot_id: &BotId, thread_id: ThreadId, priority: u8) {
    directory
        .register_thread(ThreadMeta::root(bot_id.clone(), thread_id, priority))
        .expect("root registration");
}

pub fn subthread(
    directory: &mut BotDirectory,
    bot_id: &BotId,
    thread_id: ThreadId,
    parent: &ThreadId,
    priority: u8,
) {
    directory
        .register_thread(ThreadMeta::subthread(
            bot_id.clone(),
            thread_id,
            parent.clone(),
            priority,
        ))
        .expect("subthread registration");
}
