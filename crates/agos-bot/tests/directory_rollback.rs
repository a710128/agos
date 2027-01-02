//! Directory rollback helper tests for failed thread creation.
//!
//! Invariants: INV-BOT-2, INV-KER-2.

mod support;

use agos_bot::BotDirectory;
use support::{Ids, register_active_bot, root, subthread};

#[test]
fn inv_bot_2_inv_ker_2_directory_rollback_new_thread_removes_only_leaf_nodes() {
    let ids = Ids::new();
    let bot_id = ids.bot();
    let mut directory = BotDirectory::new();
    register_active_bot(&mut directory, bot_id.clone());
    let root_id = ids.thread();
    let child_id = ids.thread();
    root(&mut directory, &bot_id, root_id.clone(), 128);
    subthread(&mut directory, &bot_id, child_id.clone(), &root_id, 128);
    assert_eq!(directory.roots(&bot_id), vec![root_id.clone()]);
    assert_eq!(directory.children(&root_id), vec![child_id.clone()]);
    // Non-leaf rollback is rejected without mutation.
    assert!(!directory.rollback_new_thread(&root_id));
    assert!(directory.contains_thread(&root_id));
    assert!(directory.contains_thread(&child_id));
    // Leaf rollback removes the durable node and its parent/root indexes.
    assert!(directory.rollback_new_thread(&child_id));
    assert!(!directory.contains_thread(&child_id));
    assert!(directory.children(&root_id).is_empty());
    assert!(!directory.rollback_new_thread(&child_id));
    // Now the root is a leaf and can be rolled back too.
    assert!(directory.rollback_new_thread(&root_id));
    assert!(!directory.contains_thread(&root_id));
    assert!(directory.roots(&bot_id).is_empty());
    assert!(!directory.rollback_new_thread(&ids.thread()));
}
