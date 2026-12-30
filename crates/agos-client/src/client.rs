//! Connected protocol client with typed v0 RPC wrappers.
//!
//! Spec: docs/architecture/protocol.md

use crate::config::ClientConfig;
use crate::error::ClientError;
use crate::subscription::Subscription;
use crate::transport::{Shared, spawn_reader};
use agos_protocol::{
    BotCreateParams, BotCreateResult, BotDeleteParams, BotDeleteResult, BotGetParams, BotGetResult,
    JsonRpcRequest, JsonRpcResponse, METHOD_BOT_CREATE, METHOD_BOT_DELETE, METHOD_BOT_GET,
    METHOD_SCHEDULER_METRICS, METHOD_THREAD_BACKGROUND, METHOD_THREAD_CREATE, METHOD_THREAD_DELETE,
    METHOD_THREAD_GET, METHOD_THREAD_INBOX, METHOD_THREAD_INBOX_CANCEL, METHOD_THREAD_INBOX_QUEUE,
    METHOD_THREAD_INBOX_STEER, METHOD_THREAD_INTERRUPT, METHOD_THREAD_SEND,
    METHOD_THREAD_SUBSCRIBE, METHOD_THREAD_TERMINATE, METHOD_THREAD_UNSUBSCRIBE, RequestId,
    SchedulerMetricsDto, SchedulerMetricsParams, ThreadBackgroundParams, ThreadBackgroundResult,
    ThreadCreateParams, ThreadCreateResult, ThreadDeleteParams, ThreadDeleteResult,
    ThreadGetParams, ThreadGetResult, ThreadInboxCancelParams, ThreadInboxCancelResult,
    ThreadInboxParams, ThreadInboxQueueParams, ThreadInboxQueueResult, ThreadInboxResult,
    ThreadInboxSteerParams, ThreadInboxSteerResult, ThreadInterruptParams, ThreadInterruptResult,
    ThreadSendParams, ThreadSendResult, ThreadSubscribeParams, ThreadSubscribeResult,
    ThreadTerminateParams, ThreadTerminateResult, ThreadUnsubscribeParams, ThreadUnsubscribeResult,
};
use std::fmt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

macro_rules! rpc_blocking {
    ($client:expr, $method:expr, $params:expr) => {{
        let method = $method;
        let request = JsonRpcRequest::with_params($client.next_request_id(), method, $params)
            .map_err(|error| ClientError::Protocol {
                message: format!("failed to encode {method} params: {error}"),
            })?;
        $client.send_request(request)
    }};
}

struct Inner {
    shared: Arc<Shared>,
    socket_path: PathBuf,
    request_timeout: Option<Duration>,
    reader_thread: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.shared.fail_connection(ClientError::ConnectionClosed {
            message: "client dropped".to_owned(),
        });
        let handle = self
            .reader_thread
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }
}

/// Multiplexed client connection to an Agos server over a Unix domain socket.
///
/// The client uses a background reader thread for responses and notifications.
/// A single connection can carry interleaved requests, responses, and multiple
/// Thread subscriptions; clones share the same underlying connection.
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("socket_path", &self.inner.socket_path)
            .finish_non_exhaustive()
    }
}

impl Client {
    /// Connect to an Agos server using the default request timeout.
    pub fn connect(socket_path: impl AsRef<Path>) -> Result<Self, ClientError> {
        Self::connect_with_config(ClientConfig::new(socket_path.as_ref().to_path_buf()))
    }

    /// Connect to an Agos server with an explicit client configuration.
    pub fn connect_with_config(config: ClientConfig) -> Result<Self, ClientError> {
        let stream = UnixStream::connect(&config.socket_path).map_err(|error| ClientError::Io {
            operation: "connect",
            message: format!("{}: {error}", config.socket_path.display()),
        })?;
        let reader_stream = stream.try_clone().map_err(|error| ClientError::Io {
            operation: "clone socket",
            message: error.to_string(),
        })?;
        let shared = Arc::new(Shared::new(stream));
        let reader_shared = Arc::clone(&shared);
        let handle = spawn_reader(reader_stream, reader_shared).map_err(|error| {
            shared.fail_connection(ClientError::Io {
                operation: "spawn reader",
                message: error.to_string(),
            });
            ClientError::Io {
                operation: "spawn reader",
                message: error.to_string(),
            }
        })?;
        Ok(Self {
            inner: Arc::new(Inner {
                shared,
                socket_path: config.socket_path,
                request_timeout: config.request_timeout,
                reader_thread: Mutex::new(Some(handle)),
            }),
        })
    }

    /// Socket path this client connected to.
    pub fn socket_path(&self) -> &Path {
        &self.inner.socket_path
    }

    /// Send a prebuilt JSON-RPC request and wait for its success response.
    ///
    /// JSON-RPC error responses are converted to [`ClientError::Rpc`]. A response
    /// with an unexpected id fails the connection with
    /// [`ClientError::UnexpectedResponseId`].
    pub fn send_request(&self, request: JsonRpcRequest) -> Result<JsonRpcResponse, ClientError> {
        self.inner
            .shared
            .send_request(request, self.inner.request_timeout)
    }

    /// Send a prebuilt JSON-RPC request with an explicit timeout override.
    pub fn send_request_with_timeout(
        &self,
        request: JsonRpcRequest,
        timeout: Duration,
    ) -> Result<JsonRpcResponse, ClientError> {
        self.inner.shared.send_request(request, Some(timeout))
    }

    /// Call `v0.bot.create`.
    pub fn bot_create(&self, params: &BotCreateParams) -> Result<BotCreateResult, ClientError> {
        let response = rpc_blocking!(self, METHOD_BOT_CREATE, params)?;
        response.result_as().map_err(|error| ClientError::Protocol {
            message: format!("invalid {METHOD_BOT_CREATE} result: {error}"),
        })
    }

    /// Call `v0.bot.get`.
    pub fn bot_get(&self, params: &BotGetParams) -> Result<BotGetResult, ClientError> {
        let response = rpc_blocking!(self, METHOD_BOT_GET, params)?;
        response.result_as().map_err(|error| ClientError::Protocol {
            message: format!("invalid {METHOD_BOT_GET} result: {error}"),
        })
    }

    /// Call `v0.bot.delete`.
    pub fn bot_delete(&self, params: &BotDeleteParams) -> Result<BotDeleteResult, ClientError> {
        let response = rpc_blocking!(self, METHOD_BOT_DELETE, params)?;
        response.result_as().map_err(|error| ClientError::Protocol {
            message: format!("invalid {METHOD_BOT_DELETE} result: {error}"),
        })
    }

    /// Call `v0.thread.create`.
    pub fn thread_create(
        &self,
        params: &ThreadCreateParams,
    ) -> Result<ThreadCreateResult, ClientError> {
        let response = rpc_blocking!(self, METHOD_THREAD_CREATE, params)?;
        response.result_as().map_err(|error| ClientError::Protocol {
            message: format!("invalid {METHOD_THREAD_CREATE} result: {error}"),
        })
    }

    /// Call `v0.thread.get`.
    pub fn thread_get(&self, params: &ThreadGetParams) -> Result<ThreadGetResult, ClientError> {
        let response = rpc_blocking!(self, METHOD_THREAD_GET, params)?;
        response.result_as().map_err(|error| ClientError::Protocol {
            message: format!("invalid {METHOD_THREAD_GET} result: {error}"),
        })
    }

    /// Call `v0.thread.send`.
    pub fn thread_send(&self, params: &ThreadSendParams) -> Result<ThreadSendResult, ClientError> {
        let response = rpc_blocking!(self, METHOD_THREAD_SEND, params)?;
        response.result_as().map_err(|error| ClientError::Protocol {
            message: format!("invalid {METHOD_THREAD_SEND} result: {error}"),
        })
    }

    /// Call `v0.thread.terminate`.
    pub fn thread_terminate(
        &self,
        params: &ThreadTerminateParams,
    ) -> Result<ThreadTerminateResult, ClientError> {
        let response = rpc_blocking!(self, METHOD_THREAD_TERMINATE, params)?;
        response.result_as().map_err(|error| ClientError::Protocol {
            message: format!("invalid {METHOD_THREAD_TERMINATE} result: {error}"),
        })
    }

    /// Call `v0.thread.delete`.
    pub fn thread_delete(
        &self,
        params: &ThreadDeleteParams,
    ) -> Result<ThreadDeleteResult, ClientError> {
        let response = rpc_blocking!(self, METHOD_THREAD_DELETE, params)?;
        response.result_as().map_err(|error| ClientError::Protocol {
            message: format!("invalid {METHOD_THREAD_DELETE} result: {error}"),
        })
    }

    /// Call `v0.thread.interrupt`.
    pub fn thread_interrupt(
        &self,
        params: &ThreadInterruptParams,
    ) -> Result<ThreadInterruptResult, ClientError> {
        let response = rpc_blocking!(self, METHOD_THREAD_INTERRUPT, params)?;
        response.result_as().map_err(|error| ClientError::Protocol {
            message: format!("invalid {METHOD_THREAD_INTERRUPT} result: {error}"),
        })
    }

    /// Call `v0.thread.background`.
    pub fn thread_background(
        &self,
        params: &ThreadBackgroundParams,
    ) -> Result<ThreadBackgroundResult, ClientError> {
        let response = rpc_blocking!(self, METHOD_THREAD_BACKGROUND, params)?;
        response.result_as().map_err(|error| ClientError::Protocol {
            message: format!("invalid {METHOD_THREAD_BACKGROUND} result: {error}"),
        })
    }

    /// Call `v0.thread.inbox`.
    pub fn thread_inbox(
        &self,
        params: &ThreadInboxParams,
    ) -> Result<ThreadInboxResult, ClientError> {
        let response = rpc_blocking!(self, METHOD_THREAD_INBOX, params)?;
        response.result_as().map_err(|error| ClientError::Protocol {
            message: format!("invalid {METHOD_THREAD_INBOX} result: {error}"),
        })
    }

    /// Call `v0.thread.inbox.cancel`.
    pub fn inbox_cancel(
        &self,
        params: &ThreadInboxCancelParams,
    ) -> Result<ThreadInboxCancelResult, ClientError> {
        let response = rpc_blocking!(self, METHOD_THREAD_INBOX_CANCEL, params)?;
        response.result_as().map_err(|error| ClientError::Protocol {
            message: format!("invalid {METHOD_THREAD_INBOX_CANCEL} result: {error}"),
        })
    }

    /// Call `v0.thread.inbox.steer`.
    pub fn inbox_steer(
        &self,
        params: &ThreadInboxSteerParams,
    ) -> Result<ThreadInboxSteerResult, ClientError> {
        let response = rpc_blocking!(self, METHOD_THREAD_INBOX_STEER, params)?;
        response.result_as().map_err(|error| ClientError::Protocol {
            message: format!("invalid {METHOD_THREAD_INBOX_STEER} result: {error}"),
        })
    }

    /// Call `v0.thread.inbox.queue`.
    pub fn inbox_queue(
        &self,
        params: &ThreadInboxQueueParams,
    ) -> Result<ThreadInboxQueueResult, ClientError> {
        let response = rpc_blocking!(self, METHOD_THREAD_INBOX_QUEUE, params)?;
        response.result_as().map_err(|error| ClientError::Protocol {
            message: format!("invalid {METHOD_THREAD_INBOX_QUEUE} result: {error}"),
        })
    }

    /// Call `v0.scheduler.metrics` with `{}` params.
    pub fn scheduler_metrics(&self) -> Result<SchedulerMetricsDto, ClientError> {
        self.scheduler_metrics_with_params(&SchedulerMetricsParams {})
    }

    /// Call `v0.scheduler.metrics` with explicit params.
    pub fn scheduler_metrics_with_params(
        &self,
        params: &SchedulerMetricsParams,
    ) -> Result<SchedulerMetricsDto, ClientError> {
        let response = rpc_blocking!(self, METHOD_SCHEDULER_METRICS, params)?;
        response.result_as().map_err(|error| ClientError::Protocol {
            message: format!("invalid {METHOD_SCHEDULER_METRICS} result: {error}"),
        })
    }

    /// Subscribe to a Thread and return its volatile live event stream.
    ///
    /// The returned subscription yields live raw `v0.thread.event` items in
    /// publication order during the connection lifetime; no replay/cursor is
    /// returned. Reconnect by re-subscribing and reconciling authoritative
    /// snapshots.
    pub fn thread_subscribe(
        &self,
        params: &ThreadSubscribeParams,
    ) -> Result<Subscription, ClientError> {
        let response = rpc_blocking!(self, METHOD_THREAD_SUBSCRIBE, params)?;
        let result: ThreadSubscribeResult =
            response
                .result_as()
                .map_err(|error| ClientError::Protocol {
                    message: format!("invalid {METHOD_THREAD_SUBSCRIBE} result: {error}"),
                })?;
        result
            .clone()
            .into_domain()
            .map_err(|error| ClientError::Protocol {
                message: format!("invalid {METHOD_THREAD_SUBSCRIBE} result ids: {error}"),
            })?;
        if result.thread_id != params.thread_id {
            self.inner
                .shared
                .close_local_subscription(&result.subscription_id);
            return Err(ClientError::Protocol {
                message: format!(
                    "{METHOD_THREAD_SUBSCRIBE} result thread_id {} does not match requested {}",
                    result.thread_id, params.thread_id
                ),
            });
        }
        let (receiver, close_state) = self
            .inner
            .shared
            .register_subscription(result.subscription_id.clone())?;
        Ok(Subscription::new(
            self.clone(),
            result,
            receiver,
            close_state,
        ))
    }

    /// Convenience wrapper around `v0.thread.subscribe`.
    pub fn subscribe(&self, thread_id: impl Into<String>) -> Result<Subscription, ClientError> {
        self.thread_subscribe(&ThreadSubscribeParams {
            thread_id: thread_id.into(),
        })
    }

    /// Call `v0.thread.unsubscribe`.
    ///
    /// Unknown subscription ids are reported by the server as
    /// `-32001`/`subscription_not_found` and surface as [`ClientError::Rpc`].
    pub fn thread_unsubscribe(
        &self,
        params: &ThreadUnsubscribeParams,
    ) -> Result<ThreadUnsubscribeResult, ClientError> {
        let response = rpc_blocking!(self, METHOD_THREAD_UNSUBSCRIBE, params)?;
        let result: ThreadUnsubscribeResult =
            response
                .result_as()
                .map_err(|error| ClientError::Protocol {
                    message: format!("invalid {METHOD_THREAD_UNSUBSCRIBE} result: {error}"),
                })?;
        self.inner
            .shared
            .close_local_subscription(&params.subscription_id);
        Ok(result)
    }

    /// Convenience wrapper around `v0.thread.unsubscribe`.
    pub fn unsubscribe(
        &self,
        subscription_id: impl Into<String>,
    ) -> Result<ThreadUnsubscribeResult, ClientError> {
        self.thread_unsubscribe(&ThreadUnsubscribeParams {
            subscription_id: subscription_id.into(),
        })
    }

    pub(crate) fn detach_subscription(&self, subscription_id: &str) {
        self.inner.shared.close_local_subscription(subscription_id);
    }

    fn next_request_id(&self) -> RequestId {
        self.inner.shared.next_request_id()
    }
}
