#![allow(missing_docs)]
mod support;

use agos_kernel::*;
use agos_thread::*;
use support::*;

#[test]
fn retry_limit_is_consistent_for_root_restored_and_fork_threads() {
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let driver = mock_driver(vec![]);
    let config = || RuntimeHostConfig::default().with_max_model_retries(7);
    let kernel = assemble(
        new_ports(&db.path, driver.clone(), &clock, &ids, config()),
        KernelHooks::default(),
    )
    .expect("assemble");
    let bot = kernel.create_bot(None, None).unwrap();
    let root = kernel.create_thread(&bot, None, None).unwrap();
    assert_eq!(kernel.thread_handle(&root).unwrap().max_model_retries(), 7);
    let fork = kernel
        .fork_thread(root.clone(), ForkOptions::default())
        .expect("fork");
    assert_eq!(kernel.thread_handle(&fork).unwrap().max_model_retries(), 7);
    kernel.flush_storage().unwrap();
    kernel.shutdown().unwrap();

    let restored = assemble(
        new_ports(&db.path, driver, &clock, &ids, config()),
        KernelHooks::default(),
    )
    .expect("reassemble");
    assert_eq!(
        restored.thread_handle(&root).unwrap().max_model_retries(),
        7
    );
    assert_eq!(
        restored.thread_handle(&fork).unwrap().max_model_retries(),
        7
    );
    restored.shutdown().unwrap();
}
