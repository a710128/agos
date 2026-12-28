//! Shared test helpers and deterministic fixtures (dev/test only).
//!
//! Spec: docs/architecture/repository.md

#![forbid(unsafe_code)]

mod child;
mod fake_server;
mod fixtures;
mod mock_script;
mod temp_dir;
mod wait;

pub use child::ChildGuard;
pub use fake_server::{FakePeer, FakeUdsServer};
pub use fixtures::{
    BOT_ID, MESSAGE_ID, REPLY_MESSAGE_ID, SUBSCRIPTION_ID, SUBSCRIPTION_ID_2, THREAD_ID,
    THREAD_ID_2, TURN_ID, UNKNOWN_SUBSCRIPTION_ID, bot_create_params, bot_create_result, bot_dto,
    bot_get_params, bot_get_result, content_text, content_text_with_provenance, message_dto,
    replay_complete_params, thread_2_dto, thread_create_params, thread_create_result, thread_dto,
    thread_get_params, thread_get_result, thread_send_params, thread_send_result,
    thread_subscribe_result, turn_block_started_params, turn_failed_params, turn_started_params,
    turn_text_delta_params,
};
pub use mock_script::{
    MockExpectation, MockScript, MockStep, MockToolCallDelta, mock_error_script,
    mock_response_script,
};
pub use temp_dir::{TempDir, write_file};
pub use wait::{wait_for_socket, wait_until};
