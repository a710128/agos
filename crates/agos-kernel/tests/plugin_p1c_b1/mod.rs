//! B1 unpublished/stale fork-point regressions for plugin P1c.

use super::*;

struct PublishBlocker {
    entered: GatePair,
    release: GatePair,
    seen: AtomicUsize,
    response_only: bool,
}

impl PublishBlocker {
    fn new() -> Arc<Self> {
        Self::with_mode(false)
    }

    fn new_response() -> Arc<Self> {
        Self::with_mode(true)
    }

    fn with_mode(response_only: bool) -> Arc<Self> {
        let gate = || {
            (
                Arc::new((Mutex::new(false), Condvar::new())),
                Arc::new((Mutex::new(false), Condvar::new())),
            )
        };
        Arc::new(Self {
            entered: gate(),
            release: gate(),
            seen: AtomicUsize::new(0),
            response_only,
        })
    }

    fn wait_entered(&self) -> bool {
        wait_until(Duration::from_secs(5), || {
            self.seen.load(Ordering::SeqCst) >= 1
        })
    }

    fn wait_in_publish(&self) {
        let (lock, cv) = &*self.entered.1;
        let mut entered = lock.lock().unwrap();
        while !*entered {
            entered = cv.wait(entered).unwrap_or_else(|e| e.into_inner());
        }
    }

    fn release(&self) {
        let (lock, cv) = &*self.release.1;
        let mut released = lock.lock().unwrap();
        *released = true;
        cv.notify_all();
    }
}

impl ThreadSubscriber for PublishBlocker {
    fn on_batch_published(&self, batch: &ThreadEventBatch) {
        let matches = if self.response_only {
            batch.events.iter().any(|event| {
                matches!(
                    &event.payload,
                    EventPayload::MessageAppended(message)
                        if matches!(message.source, MessageSource::Model)
                )
            })
        } else {
            batch.events.iter().any(|event| {
                matches!(
                    &event.payload,
                    EventPayload::ThreadHookExecuted(record)
                        if record.stage == CoreHookStage::TurnSettled
                )
            })
        };
        if !matches {
            return;
        }
        self.seen.fetch_add(1, Ordering::SeqCst);
        {
            let (lock, cv) = &*self.entered.1;
            let mut entered = lock.lock().unwrap();
            *entered = true;
            cv.notify_all();
        }
        let (lock, cv) = &*self.release.1;
        let mut released = lock.lock().unwrap();
        while !*released {
            released = cv.wait(released).unwrap_or_else(|e| e.into_inner());
        }
    }
}

#[test]
fn inv_plg_2_plg_5_b1_unpublished_observation_batch_rejects_capture_until_publish() {
    // INV-PLG-2 / INV-THR-8: from observation preview through seal and synchronous
    // publish, capture/fork stays rejected; only after publish enqueues the source
    // batch can a durable fork capture and share the observation ledger prefix.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let state = ClarityState::new("b1r");
    let observer = SettledObserver::new();
    let hooks = KernelHooks {
        lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..KernelHooks::default()
    };
    let kernel = assemble_manual(
        &db,
        mock_driver(vec![script_response(&["b1r-answer"])]),
        &clock,
        &ids,
        vec![Arc::new(ClarityFactory {
            state: state.clone(),
        })],
        vec![registration("b1r")],
        hooks,
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("source".to_owned()), None)
        .unwrap();
    let blocker = PublishBlocker::new();
    kernel
        .subscribe_thread(&thread, blocker.clone() as Arc<dyn ThreadSubscriber>)
        .unwrap();
    kernel
        .send(
            &thread,
            make_user_item(&*ids, &clock, "source turn", Delivery::Steer, true),
        )
        .unwrap();
    assert!(blocker.wait_entered());
    blocker.wait_in_publish();
    let host = state.host.lock().unwrap().clone().expect("host");
    let poll_host = Arc::clone(&host);
    let poll_thread = thread.clone();
    let attempts = Arc::new(AtomicUsize::new(0));
    let successes = Arc::new(AtomicUsize::new(0));
    let errors = Arc::new(Mutex::new(Vec::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let poll = {
        let attempts = Arc::clone(&attempts);
        let successes = Arc::clone(&successes);
        let errors = Arc::clone(&errors);
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                match poll_host.capture_fork_point(&poll_thread) {
                    Ok(_) => {
                        successes.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(HostError::Conflict(_)) => {}
                    Err(error) => errors.lock().unwrap().push(format!("{error:?}")),
                }
                attempts.fetch_add(1, Ordering::SeqCst);
                std::thread::yield_now();
            }
        })
    };
    assert!(wait_until(Duration::from_secs(5), || {
        attempts.load(Ordering::SeqCst) >= 20
    }));
    assert_eq!(
        successes.load(Ordering::SeqCst),
        0,
        "capture must remain rejected during seal/unpublished publish"
    );
    assert!(errors.lock().unwrap().is_empty());
    blocker.release();
    assert!(observer.wait_count(1, Duration::from_secs(5)));
    let mut captured = None;
    assert!(wait_until(Duration::from_secs(5), || {
        match host.capture_fork_point(&thread) {
            Ok(point) => {
                captured = Some(point);
                true
            }
            Err(_) => false,
        }
    }));
    stop.store(true, Ordering::SeqCst);
    poll.join().unwrap();
    assert!(errors.lock().unwrap().is_empty());
    let child = host
        .spawn_task_thread_at(
            captured.expect("post-publish capture"),
            durable_subthread_spec(&bot_id),
        )
        .expect("post-publish durable fork succeeds");
    kernel.flush_storage().unwrap();
    let child_events: Vec<EventEnvelope> = kernel
        .thread_handle(&child)
        .expect("child live")
        .logical_history()
        .iter_events()
        .cloned()
        .collect();
    assert!(child_events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::ThreadHookExecuted(record)
            if record.stage == CoreHookStage::TurnSettled
    )));
    let counts = kernel.storage_counts().unwrap();
    assert!(counts.forks >= 1, "durable fork persisted: {counts:?}");
    kernel.shutdown().unwrap();
}

#[test]
fn inv_plg_2_plg_5_b1_stale_preview_fork_point_rejected_after_seal() {
    // INV-PLG-2 / INV-THR-8: a preview ForkPoint Arc kept past seal shares the
    // segment id but is not pointer-identical to the committed segment Arc;
    // fork creation must reject it without creating an orphan or storage write.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let mut state = ClarityState::new("stale");
    state.b1_checks = true;
    let observer = SettledObserver::new();
    let hooks = KernelHooks {
        lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..KernelHooks::default()
    };
    let kernel = assemble_manual(
        &db,
        mock_driver(vec![script_response(&["stale-answer"])]),
        &clock,
        &ids,
        vec![Arc::new(ClarityFactory {
            state: state.clone(),
        })],
        vec![registration("stale")],
        hooks,
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("source".to_owned()), None)
        .unwrap();
    kernel
        .send(
            &thread,
            make_user_item(&*ids, &clock, "source turn", Delivery::Steer, true),
        )
        .unwrap();
    assert!(observer.wait_count(1, Duration::from_secs(5)));
    assert!(wait_until(Duration::from_secs(5), || {
        state.b1_preview_point.lock().unwrap().is_some()
    }));
    kernel.flush_storage().unwrap();
    let saved = state
        .b1_preview_point
        .lock()
        .unwrap()
        .clone()
        .expect("preview point saved");
    let host = state.host.lock().unwrap().clone().expect("host");
    let current = host
        .capture_fork_point(&thread)
        .expect("post-seal capture succeeds");
    let saved_head = saved.head.as_ref().expect("preview head");
    let current_head = current.head.as_ref().expect("committed head");
    assert_eq!(saved_head.id, current_head.id);
    assert!(!Arc::ptr_eq(saved_head, current_head));
    let before = kernel.storage_counts().unwrap();
    assert!(matches!(
        host.spawn_task_thread_at(saved.clone(), durable_subthread_spec(&bot_id)),
        Err(HostError::Conflict(_))
    ));
    assert!(matches!(
        kernel
            .hook_host()
            .spawn_task_thread_at(saved, durable_subthread_spec(&bot_id)),
        Err(HostError::Conflict(_))
    ));
    kernel.flush_storage().unwrap();
    assert_eq!(kernel.storage_counts().unwrap(), before);
    assert!(state.b1_spawned.lock().unwrap().is_empty());
    assert!(kernel.get_thread(&thread).is_ok());
    kernel.shutdown().unwrap();
}

#[test]
fn inv_plg_2_plg_5_b1_missing_head_fork_point_rejected_without_storage_writes() {
    // INV-PLG-2 / INV-THR-8: when the source has a committed head, a ForkPoint
    // with head=None is rejected by both plugin and hook host create paths
    // without creating an orphan thread or enqueuing storage writes.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let state = ClarityState::new("nonehead");
    let kernel = assemble_manual(
        &db,
        mock_driver(vec![]),
        &clock,
        &ids,
        vec![Arc::new(ClarityFactory {
            state: state.clone(),
        })],
        vec![registration("nonehead")],
        KernelHooks::default(),
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("source".to_owned()), None)
        .unwrap();
    kernel.flush_storage().unwrap();
    let host = state.host.lock().unwrap().clone().expect("host");
    let point = host
        .capture_fork_point(&thread)
        .expect("committed capture succeeds");
    assert!(point.head.is_some());
    let mut missing = point;
    missing.head = None;
    let before = kernel.storage_counts().unwrap();
    assert!(matches!(
        host.spawn_task_thread_at(missing.clone(), durable_subthread_spec(&bot_id)),
        Err(HostError::Conflict(_))
    ));
    assert!(matches!(
        kernel
            .hook_host()
            .spawn_task_thread_at(missing, durable_subthread_spec(&bot_id)),
        Err(HostError::Conflict(_))
    ));
    kernel.flush_storage().unwrap();
    assert_eq!(kernel.storage_counts().unwrap(), before);
    assert!(state.b1_spawned.lock().unwrap().is_empty());
    kernel.shutdown().unwrap();
}

#[test]
fn inv_plg_6_inv_thr_8_inv_pers_3_observation_fork_rule_preview_unpublished_publish_ledger() {
    // INV-PLG-6 / INV-THR-8 / INV-PERS-3: observation hooks may observe, write
    // their own directory, keep lightweight accounting, and schedule async work;
    // they cannot rely on an unpublished batch as fork prefix. Capture is
    // rejected during preview and sealed-unpublished publish, then succeeds
    // after publish with a durable fork prefix containing the observation ledger.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let gate: GatePair = (
        Arc::new((Mutex::new(false), Condvar::new())),
        Arc::new((Mutex::new(false), Condvar::new())),
    );
    let mut state = ClarityState::new("rule");
    state.hook_gate = Some((ThreadHookStage::TurnSettled, gate.clone()));
    let observer = SettledObserver::new();
    let hooks = KernelHooks {
        lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..KernelHooks::default()
    };
    let kernel = assemble_manual(
        &db,
        mock_driver(vec![script_response(&["rule-answer"])]),
        &clock,
        &ids,
        vec![Arc::new(ClarityFactory {
            state: state.clone(),
        })],
        vec![registration("rule")],
        hooks,
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("source".to_owned()), None)
        .unwrap();
    let blocker = PublishBlocker::new();
    kernel
        .subscribe_thread(&thread, blocker.clone() as Arc<dyn ThreadSubscriber>)
        .unwrap();
    kernel
        .send(
            &thread,
            make_user_item(&*ids, &clock, "rule turn", Delivery::Steer, true),
        )
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        state
            .logs
            .lock()
            .unwrap()
            .iter()
            .any(|entry| entry.starts_with("hook_entered:turn_settled:"))
    }));
    let host = state.host.lock().unwrap().clone().expect("host");
    let poll_host = Arc::clone(&host);
    let poll_thread = thread.clone();
    let attempts = Arc::new(AtomicUsize::new(0));
    let successes = Arc::new(AtomicUsize::new(0));
    let errors = Arc::new(Mutex::new(Vec::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let poll = {
        let attempts = Arc::clone(&attempts);
        let successes = Arc::clone(&successes);
        let errors = Arc::clone(&errors);
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                match poll_host.capture_fork_point(&poll_thread) {
                    Ok(_) => {
                        successes.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(HostError::Conflict(_)) => {}
                    Err(error) => errors.lock().unwrap().push(format!("{error:?}")),
                }
                attempts.fetch_add(1, Ordering::SeqCst);
                std::thread::yield_now();
            }
        })
    };
    assert!(wait_until(Duration::from_secs(5), || {
        attempts.load(Ordering::SeqCst) >= 20
    }));
    assert_eq!(
        successes.load(Ordering::SeqCst),
        0,
        "capture must be rejected during observation preview"
    );
    {
        let (lock, cv) = &*gate.1;
        let mut released = lock.lock().unwrap();
        *released = true;
        cv.notify_all();
    }
    assert!(blocker.wait_entered());
    blocker.wait_in_publish();
    let attempts_at_publish = attempts.load(Ordering::SeqCst);
    assert!(wait_until(Duration::from_secs(5), || {
        attempts.load(Ordering::SeqCst) >= attempts_at_publish + 20
    }));
    assert_eq!(
        successes.load(Ordering::SeqCst),
        0,
        "capture must be rejected while sealed observation batch is unpublished"
    );
    blocker.release();
    assert!(observer.wait_count(1, Duration::from_secs(5)));
    let mut captured = None;
    assert!(wait_until(Duration::from_secs(5), || {
        match host.capture_fork_point(&thread) {
            Ok(point) => {
                captured = Some(point);
                true
            }
            Err(_) => false,
        }
    }));
    stop.store(true, Ordering::SeqCst);
    poll.join().unwrap();
    assert!(errors.lock().unwrap().is_empty());
    let child = host
        .spawn_task_thread_at(
            captured.expect("post-publish capture"),
            durable_subthread_spec(&bot_id),
        )
        .expect("post-publish durable fork succeeds");
    kernel.flush_storage().unwrap();
    let child_events: Vec<EventEnvelope> = kernel
        .thread_handle(&child)
        .expect("child live")
        .logical_history()
        .iter_events()
        .cloned()
        .collect();
    assert!(child_events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::ThreadHookExecuted(record)
            if record.stage == CoreHookStage::TurnSettled
    )));
    let counts = kernel.storage_counts().unwrap();
    assert!(counts.forks >= 1, "durable fork persisted: {counts:?}");
    kernel.shutdown().unwrap();
}

#[test]
fn inv_plg_6_inv_thr_8_no_observation_hook_does_not_fence_fork_during_publish() {
    // INV-PLG-6 / INV-THR-8: with no registered observation hook for the
    // stage, completion must not create a preview or block fork capture while
    // the response batch publishes synchronously.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let kernel = assemble_manual(
        &db,
        mock_driver(vec![script_response(&["no-hook-answer"])]),
        &clock,
        &ids,
        Vec::new(),
        Vec::new(),
        KernelHooks::default(),
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("source".to_owned()), None)
        .unwrap();
    let blocker = PublishBlocker::new_response();
    kernel
        .subscribe_thread(&thread, blocker.clone() as Arc<dyn ThreadSubscriber>)
        .unwrap();
    kernel
        .send(
            &thread,
            make_user_item(&*ids, &clock, "no hook turn", Delivery::Steer, true),
        )
        .unwrap();
    assert!(blocker.wait_entered());
    blocker.wait_in_publish();
    let handle = kernel.thread_handle(&thread).expect("thread live");
    assert!(!handle.has_unpublished_observation());
    let point = kernel
        .hook_host()
        .capture_fork_point(&thread)
        .expect("no observation hook means fork capture is not fenced");
    assert!(point.head.is_some());
    blocker.release();
    kernel.shutdown().unwrap();
}
