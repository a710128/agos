#![allow(dead_code)]

//! Deterministic test doubles for the `agos-bot` port boundaries.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use agos_bot::{
    BotHostError, BotLifecycleEvent, BotLifecycleObserver, BotManager, BotThread, BotThreadHost,
};
use agos_domain::events::{TombstoneCauseKindPayload, TombstoneCausePayload};
use agos_domain::{Bot, BotId, Thread as DomainThread, ThreadId, ThreadStatus, Timestamp};
use agos_thread::{CloseOperation, CloseOutcome, ThreadError};

pub fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

pub fn ts(ms: u64) -> Timestamp {
    Timestamp::from_unix_millis(ms)
}

pub fn id(prefix: &str, n: u32) -> String {
    format!("{prefix}0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a{n:02x}")
}

pub fn bot_id(n: u32) -> BotId {
    BotId::parse(id("bot_", n)).expect("valid bot id")
}

pub fn thread_id(n: u32) -> ThreadId {
    ThreadId::parse(id("thr_", n)).expect("valid thread id")
}

fn cause_kind_label(kind: TombstoneCauseKindPayload) -> &'static str {
    match kind {
        TombstoneCauseKindPayload::ThreadTerminate => "thread_terminate",
        TombstoneCauseKindPayload::ThreadDelete => "thread_delete",
        TombstoneCauseKindPayload::BotDelete => "bot_delete",
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloseRecord {
    pub thread_id: ThreadId,
    pub operation: CloseOperation,
    pub cause: TombstoneCausePayload,
    pub reason: Option<String>,
}

pub struct FakeThread {
    entity: Mutex<DomainThread>,
    history: Mutex<Vec<String>>,
    closes: Mutex<Vec<CloseRecord>>,
    log: Arc<Mutex<Vec<String>>>,
}

impl FakeThread {
    pub fn new(entity: DomainThread, log: Arc<Mutex<Vec<String>>>) -> Self {
        Self {
            entity: Mutex::new(entity),
            history: Mutex::new(vec!["committed-history".to_owned()]),
            closes: Mutex::new(Vec::new()),
            log,
        }
    }

    pub fn closes(&self) -> Vec<CloseRecord> {
        lock(&self.closes).clone()
    }

    pub fn history(&self) -> Vec<String> {
        lock(&self.history).clone()
    }
}

impl BotThread for FakeThread {
    fn entity(&self) -> Result<DomainThread, ThreadError> {
        Ok(lock(&self.entity).clone())
    }

    fn status(&self) -> ThreadStatus {
        lock(&self.entity).status()
    }

    fn close(
        &self,
        operation: CloseOperation,
        cause: TombstoneCausePayload,
        reason: Option<String>,
    ) -> Result<CloseOutcome, ThreadError> {
        let mut entity = lock(&self.entity);
        let status = entity.status();
        let affected = match operation {
            CloseOperation::Terminate => status == ThreadStatus::Active,
            CloseOperation::Delete => status != ThreadStatus::Deleted,
        };
        if affected {
            let next = match operation {
                CloseOperation::Terminate => ThreadStatus::Terminated,
                CloseOperation::Delete => ThreadStatus::Deleted,
            };
            *entity = entity.clone().with_status(next);
            let op_label = match operation {
                CloseOperation::Terminate => "Terminate",
                CloseOperation::Delete => "Delete",
            };
            let thread_id = entity.id().clone();
            lock(&self.closes).push(CloseRecord {
                thread_id: thread_id.clone(),
                operation,
                cause: cause.clone(),
                reason,
            });
            lock(&self.log).push(format!(
                "close:{}:{}:{}",
                thread_id,
                op_label,
                cause_kind_label(cause.kind)
            ));
        }
        Ok(CloseOutcome {
            affected,
            events: Vec::new(),
        })
    }
}

pub struct FakeHost {
    threads: Mutex<HashMap<ThreadId, Arc<FakeThread>>>,
    registered_bots: Mutex<Vec<Bot>>,
    unregistered_bots: Mutex<Vec<BotId>>,
    closed_batches: Mutex<Vec<Vec<ThreadId>>>,
    log: Arc<Mutex<Vec<String>>>,
}

impl FakeHost {
    pub fn new(log: Arc<Mutex<Vec<String>>>) -> Self {
        Self {
            threads: Mutex::new(HashMap::new()),
            registered_bots: Mutex::new(Vec::new()),
            unregistered_bots: Mutex::new(Vec::new()),
            closed_batches: Mutex::new(Vec::new()),
            log,
        }
    }

    pub fn add_thread(&self, thread: Arc<FakeThread>) {
        let entity = thread.entity().expect("fake thread entity");
        lock(&self.threads).insert(entity.id().clone(), thread);
    }

    pub fn fake_thread(&self, thread_id: &ThreadId) -> Option<Arc<FakeThread>> {
        lock(&self.threads).get(thread_id).cloned()
    }

    pub fn registered_bots(&self) -> Vec<Bot> {
        lock(&self.registered_bots).clone()
    }

    pub fn unregistered_bots(&self) -> Vec<BotId> {
        lock(&self.unregistered_bots).clone()
    }

    pub fn closed_batches(&self) -> Vec<Vec<ThreadId>> {
        lock(&self.closed_batches).clone()
    }
}

impl BotThreadHost for FakeHost {
    fn thread(&self, thread_id: &ThreadId) -> Option<Arc<dyn BotThread>> {
        lock(&self.threads)
            .get(thread_id)
            .cloned()
            .map(|thread| thread as Arc<dyn BotThread>)
    }

    fn register_bot(&self, bot: &Bot) -> Result<(), BotHostError> {
        lock(&self.registered_bots).push(bot.clone());
        lock(&self.log).push(format!("host:register_bot:{}", bot.id()));
        Ok(())
    }

    fn unregister_bot(&self, bot_id: &BotId) {
        lock(&self.unregistered_bots).push(bot_id.clone());
        lock(&self.log).push(format!("host:unregister_bot:{bot_id}"));
    }

    fn threads_closed(&self, affected: &[ThreadId]) {
        lock(&self.closed_batches).push(affected.to_vec());
        lock(&self.log).push("host:threads_closed".to_owned());
    }
}

pub struct RecordingObserver {
    events: Mutex<Vec<BotLifecycleEvent>>,
    log: Arc<Mutex<Vec<String>>>,
}

impl RecordingObserver {
    pub fn new(log: Arc<Mutex<Vec<String>>>) -> Self {
        Self {
            events: Mutex::new(Vec::new()),
            log,
        }
    }

    pub fn events(&self) -> Vec<BotLifecycleEvent> {
        lock(&self.events).clone()
    }
}

impl BotLifecycleObserver for RecordingObserver {
    fn observe(&self, event: &BotLifecycleEvent) {
        lock(&self.log).push(format!("event:{}", event.kind()));
        lock(&self.events).push(event.clone());
    }
}

pub struct Harness {
    pub manager: Arc<BotManager>,
    pub host: Arc<FakeHost>,
    pub observer: Arc<RecordingObserver>,
    pub log: Arc<Mutex<Vec<String>>>,
}

impl Harness {
    pub fn new() -> Self {
        let log = Arc::new(Mutex::new(Vec::new()));
        let host = Arc::new(FakeHost::new(Arc::clone(&log)));
        let observer = Arc::new(RecordingObserver::new(Arc::clone(&log)));
        let manager = Arc::new(BotManager::new(host.clone(), observer.clone()));
        Self {
            manager,
            host,
            observer,
            log,
        }
    }

    pub fn add_thread(
        &self,
        thread_id: ThreadId,
        bot_id: BotId,
        parent: Option<ThreadId>,
        status: ThreadStatus,
    ) -> Arc<FakeThread> {
        let entity = DomainThread::from_parts(thread_id, bot_id, None, parent, 128, status, ts(1));
        let thread = Arc::new(FakeThread::new(entity.clone(), Arc::clone(&self.log)));
        self.host.add_thread(Arc::clone(&thread));
        self.manager.register_thread(&entity);
        thread
    }

    pub fn add_restored_host_thread(&self, entity: DomainThread) -> Arc<FakeThread> {
        let thread = Arc::new(FakeThread::new(entity, Arc::clone(&self.log)));
        self.host.add_thread(Arc::clone(&thread));
        thread
    }
}
