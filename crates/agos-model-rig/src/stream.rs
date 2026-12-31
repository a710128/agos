//! Pull-based neutral stream over rig completion streaming with cancellation.
//!
//! Spec: docs/architecture/models.md

use crate::error::map_provider_error;
use crate::mapping::{CompletionMeta, RigStreamNormalizer, normalize_stream_item};
use agos_model::{CancellationToken, ModelError, ModelEvent, ModelStream};
use futures::StreamExt;
use rig_core::error::ProviderError;
use rig_core::operation::Completion;
use rig_core::streaming::{Item, StreamEvent as RigStreamEvent, Streamed};
use std::collections::VecDeque;
use std::sync::Mutex;
use tokio::runtime::Handle;
use tokio::sync::oneshot;

#[cfg(test)]
use std::pin::Pin;
#[cfg(test)]
use std::task::{Context, Poll};

/// Stream returned for an input whose cancellation token was already cancelled.
pub(crate) struct PreCancelledStream {
    emitted: bool,
}

impl PreCancelledStream {
    pub(crate) fn new() -> Self {
        Self { emitted: false }
    }
}

impl ModelStream for PreCancelledStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        if self.emitted {
            return None;
        }
        self.emitted = true;
        Some(ModelEvent::Error(ModelError::cancelled()))
    }
}

#[cfg(test)]
type BoxedItemStream =
    Box<dyn futures::Stream<Item = Result<Item<RigStreamEvent>, ProviderError>> + Unpin + Send>;

#[cfg(test)]
pub(crate) struct FakeSource {
    pub(crate) items: BoxedItemStream,
    pub(crate) finish: Result<CompletionMeta, Box<ProviderError>>,
}

enum StreamSource {
    Rig(Streamed<Completion>),
    #[cfg(test)]
    Fake(FakeSource),
}

impl StreamSource {
    async fn next_item(&mut self) -> Option<Result<Item<RigStreamEvent>, ProviderError>> {
        match self {
            Self::Rig(stream) => stream.next().await,
            #[cfg(test)]
            Self::Fake(fake) => fake.items.next().await,
        }
    }

    async fn finish(self) -> Result<CompletionMeta, Box<ProviderError>> {
        match self {
            Self::Rig(stream) => stream
                .finish()
                .await
                .map(CompletionMeta::from_response)
                .map_err(Box::new),
            #[cfg(test)]
            Self::Fake(fake) => fake.finish,
        }
    }
}

#[allow(clippy::large_enum_variant)]
enum StreamStep {
    Cancelled,
    Item(Option<Result<Item<RigStreamEvent>, Box<ProviderError>>>),
}

#[allow(clippy::large_enum_variant)]
enum FinishStep {
    Cancelled,
    Finished(Result<CompletionMeta, Box<ProviderError>>),
}

/// Blocking pull-based neutral stream driven by the shared driver runtime.
///
/// The stream holds only a [`Handle`] clone to the process-wide runtime, never
/// ownership of the runtime itself, so dropping one stream cannot shut down
/// the runtime hosting shared reqwest/hyper connection tasks (INV-MODEL-6).
/// Cancellation is observed with a one-shot notification registered on the
/// pure-`std` [`CancellationToken`]; the active future is dropped promptly
/// when cancelled or when the stream itself is dropped. Any late rig events
/// after cancellation or a terminal event are ignored.
pub(crate) struct RigModelStream {
    runtime: Handle,
    source: Option<StreamSource>,
    cancel_rx: oneshot::Receiver<()>,
    cancellation: CancellationToken,
    normalizer: RigStreamNormalizer,
    pending: VecDeque<ModelEvent>,
    finished: bool,
}

impl RigModelStream {
    pub(crate) fn new(
        runtime: Handle,
        stream: Streamed<Completion>,
        cancellation: CancellationToken,
    ) -> Self {
        Self::with_source(runtime, StreamSource::Rig(stream), cancellation)
    }

    #[cfg(test)]
    pub(crate) fn for_test(
        items: BoxedItemStream,
        finish: Result<CompletionMeta, Box<ProviderError>>,
        cancellation: CancellationToken,
    ) -> Self {
        let runtime = crate::runtime::handle().expect("test runtime builds");
        Self::with_source(
            runtime,
            StreamSource::Fake(FakeSource { items, finish }),
            cancellation,
        )
    }

    fn with_source(runtime: Handle, source: StreamSource, cancellation: CancellationToken) -> Self {
        let (cancel_tx, cancel_rx) = oneshot::channel();
        let cancel_tx = Mutex::new(Some(cancel_tx));
        cancellation.on_cancel(move || {
            let sender = cancel_tx.lock().ok().and_then(|mut guard| guard.take());
            if let Some(sender) = sender {
                let _ = sender.send(());
            }
        });
        Self {
            runtime,
            source: Some(source),
            cancel_rx,
            cancellation,
            normalizer: RigStreamNormalizer::new(),
            pending: VecDeque::new(),
            finished: false,
        }
    }
}

impl Drop for RigModelStream {
    fn drop(&mut self) {
        self.finished = true;
        self.pending.clear();
        self.source = None;
    }
}

impl ModelStream for RigModelStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        loop {
            if self.finished {
                self.pending.clear();
                return None;
            }
            if self.cancellation.is_cancelled() {
                self.finished = true;
                self.source = None;
                self.pending.clear();
                return Some(ModelEvent::Error(ModelError::cancelled()));
            }
            if let Some(event) = self.pending.pop_front() {
                if event.is_terminal() {
                    self.finished = true;
                    self.source = None;
                    self.pending.clear();
                }
                return Some(event);
            }
            let Some(source) = self.source.take() else {
                self.finished = true;
                return None;
            };
            let (step, source) = {
                let runtime = &self.runtime;
                let cancel_rx = &mut self.cancel_rx;
                runtime.block_on(async move {
                    let mut source = source;
                    let step = tokio::select! {
                        biased;
                        _ = cancel_rx => StreamStep::Cancelled,
                        item = source.next_item() => {
                            StreamStep::Item(item.map(|result| result.map_err(Box::new)))
                        }
                    };
                    (step, source)
                })
            };
            match step {
                StreamStep::Cancelled => {
                    self.finished = true;
                    self.pending.clear();
                    drop(source);
                    return Some(ModelEvent::Error(ModelError::cancelled()));
                }
                StreamStep::Item(Some(Ok(item))) => {
                    self.source = Some(source);
                    let events = normalize_stream_item(&mut self.normalizer, item);
                    self.pending.extend(events);
                    continue;
                }
                StreamStep::Item(Some(Err(error))) => {
                    self.finished = true;
                    self.pending.clear();
                    drop(source);
                    return Some(ModelEvent::Error(map_provider_error(&error)));
                }
                StreamStep::Item(None) => {
                    let finish = {
                        let runtime = &self.runtime;
                        let cancel_rx = &mut self.cancel_rx;
                        runtime.block_on(async move {
                            tokio::select! {
                                biased;
                                _ = cancel_rx => FinishStep::Cancelled,
                                result = source.finish() => FinishStep::Finished(result),
                            }
                        })
                    };
                    match finish {
                        FinishStep::Cancelled => {
                            self.finished = true;
                            self.pending.clear();
                            return Some(ModelEvent::Error(ModelError::cancelled()));
                        }
                        FinishStep::Finished(Ok(meta)) => {
                            let event = meta.into_completed_event();
                            self.finished = true;
                            self.pending.clear();
                            return Some(event);
                        }
                        FinishStep::Finished(Err(error)) => {
                            self.finished = true;
                            self.pending.clear();
                            return Some(ModelEvent::Error(map_provider_error(&error)));
                        }
                    }
                }
            }
        }
    }
}

/// A test-only stream that reports one polled signal and then stays pending.
#[cfg(test)]
pub(crate) struct SignalingPendingStream {
    pub(crate) polled: std::sync::mpsc::Sender<()>,
}

#[cfg(test)]
impl futures::Stream for SignalingPendingStream {
    type Item = Result<Item<RigStreamEvent>, ProviderError>;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let _ = self.polled.send(());
        Poll::Pending
    }
}

#[cfg(test)]
struct DropSignalStream {
    dropped: std::sync::mpsc::Sender<()>,
}

#[cfg(test)]
impl futures::Stream for DropSignalStream {
    type Item = Result<Item<RigStreamEvent>, ProviderError>;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Pending
    }
}

#[cfg(test)]
impl Drop for DropSignalStream {
    fn drop(&mut self) {
        let _ = self.dropped.send(());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_model::FinishReason;
    use rig_core::completion::{FinishReason as RigFinishReason, Usage};
    use rig_core::serde_json::json;
    use rig_core::streaming::Part;

    fn complete_meta() -> CompletionMeta {
        CompletionMeta {
            finish_reason: None,
            usage: Usage::default(),
            has_tool_calls: false,
            response_error: None,
        }
    }

    #[test]
    fn inv_model_2_model_4_stream_yields_normalized_events_then_completed_unknown_finish() {
        // INV-MODEL-2, INV-MODEL-4: stream events normalize in order and the
        // terminal completion carries the closed Unknown finish reason and
        // opaque usage JSON.
        let token = CancellationToken::new();
        let items: BoxedItemStream = Box::new(futures::stream::iter(vec![
            Ok(Item::Event(RigStreamEvent::Text {
                part: Part::new(0),
                text: "hello".to_owned(),
            })),
            Ok(Item::Unknown(json!({"ignored": true}).into())),
        ]));
        let mut stream = RigModelStream::for_test(
            items,
            Ok(CompletionMeta {
                finish_reason: Some(RigFinishReason::Other("vendor_custom".to_owned())),
                usage: Usage::new().input_tokens(5).output_tokens(2),
                has_tool_calls: false,
                response_error: None,
            }),
            token,
        );
        assert_eq!(
            stream.next_event(),
            Some(ModelEvent::TextDelta {
                delta: "hello".to_owned()
            })
        );
        assert_eq!(
            stream.next_event(),
            Some(ModelEvent::Completed {
                finish_reason: FinishReason::Unknown,
                usage: Some(json!({"input_tokens": 5, "output_tokens": 2})),
            })
        );
        assert_eq!(stream.next_event(), None);
        assert_eq!(stream.next_event(), None);
    }

    #[test]
    fn inv_model_5_cancellation_drops_pending_late_events_and_finishes_as_cancelled() {
        // INV-MODEL-5: cancellation after a partial stream discards remaining
        // events and yields one non-retryable cancelled terminal event.
        let token = CancellationToken::new();
        let items: BoxedItemStream = Box::new(futures::stream::iter(vec![
            Ok(Item::Event(RigStreamEvent::Text {
                part: Part::new(0),
                text: "first".to_owned(),
            })),
            Ok(Item::Event(RigStreamEvent::Text {
                part: Part::new(0),
                text: "late".to_owned(),
            })),
        ]));
        let mut stream = RigModelStream::for_test(items, Ok(complete_meta()), token.clone());
        assert_eq!(
            stream.next_event(),
            Some(ModelEvent::TextDelta {
                delta: "first".to_owned()
            })
        );
        token.cancel();
        match stream.next_event() {
            Some(ModelEvent::Error(error)) => {
                assert_eq!(error.kind(), agos_model::ModelErrorKind::Cancelled);
                assert!(!error.retryable());
            }
            other => panic!("expected cancelled error, got {other:?}"),
        }
        assert_eq!(stream.next_event(), None);
    }

    #[test]
    fn inv_model_5_inflight_cancellation_stops_pending_stream_without_waiting() {
        // INV-MODEL-5: cancellation while a provider future is pending wakes
        // the blocking pull immediately and returns a cancelled terminal error.
        let token = CancellationToken::new();
        let (polled_tx, polled_rx) = std::sync::mpsc::channel();
        let items: BoxedItemStream = Box::new(SignalingPendingStream { polled: polled_tx });
        let mut stream = RigModelStream::for_test(items, Ok(complete_meta()), token.clone());
        let worker = std::thread::spawn(move || {
            let event = stream.next_event();
            (stream, event)
        });
        polled_rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("stream polled");
        token.cancel();
        let (mut stream, event) = worker.join().expect("worker joined");
        match event {
            Some(ModelEvent::Error(error)) => {
                assert_eq!(error.kind(), agos_model::ModelErrorKind::Cancelled);
                assert!(!error.retryable());
            }
            other => panic!("expected cancelled error, got {other:?}"),
        }
        assert_eq!(stream.next_event(), None);
    }

    #[test]
    fn inv_model_1_inband_provider_error_maps_to_neutral_terminal_error() {
        // INV-MODEL-1: in-band rig provider errors normalize to
        // neutral terminal errors with final retryable classification.
        use rig_core::error::ProviderError;
        let items: BoxedItemStream = Box::new(futures::stream::iter(vec![Err(
            ProviderError::from_http_response(http::StatusCode::TOO_MANY_REQUESTS, "slow down"),
        )]));
        let mut stream =
            RigModelStream::for_test(items, Ok(complete_meta()), CancellationToken::new());
        match stream.next_event() {
            Some(ModelEvent::Error(error)) => {
                assert_eq!(error.kind(), agos_model::ModelErrorKind::Failed);
                assert!(error.retryable());
                assert_eq!(error.http_status(), Some(429));
                assert_eq!(error.agos_code(), Some("rate_limited"));
            }
            other => panic!("expected mapped provider error, got {other:?}"),
        }
        assert_eq!(stream.next_event(), None);
    }

    #[test]
    fn inv_model_1_truncated_stream_maps_to_retryable_neutral_error() {
        // INV-MODEL-1: an in-band truncated rig stream maps to a retryable
        // neutral transport error and terminates the stream once.
        use rig_core::error::ProviderError;
        let items: BoxedItemStream =
            Box::new(futures::stream::iter(vec![Err(ProviderError::Truncated)]));
        let mut stream =
            RigModelStream::for_test(items, Ok(complete_meta()), CancellationToken::new());
        match stream.next_event() {
            Some(ModelEvent::Error(error)) => {
                assert_eq!(error.kind(), agos_model::ModelErrorKind::Failed);
                assert!(error.retryable());
                assert_eq!(error.http_status(), None);
                assert_eq!(error.agos_code(), Some("transport_error"));
            }
            other => panic!("expected mapped truncated stream error, got {other:?}"),
        }
        assert_eq!(stream.next_event(), None);
    }

    #[test]
    fn inv_model_5_dropping_stream_drops_inflight_rig_source() {
        // INV-MODEL-5: dropping the neutral stream cancels/drops the underlying
        // provider stream instead of leaking it.
        let (dropped_tx, dropped_rx) = std::sync::mpsc::channel();
        let items: BoxedItemStream = Box::new(DropSignalStream {
            dropped: dropped_tx,
        });
        let stream = RigModelStream::for_test(items, Ok(complete_meta()), CancellationToken::new());
        drop(stream);
        dropped_rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("underlying rig source dropped");
    }
}
