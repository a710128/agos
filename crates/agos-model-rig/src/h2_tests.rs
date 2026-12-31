//! Offline TLS + HTTP/2 regression tests for the rig driver runtime lifecycle.
//!
//! Spec: docs/architecture/models.md (INV-MODEL-6)

use crate::{RigModelConfig, RigModelDriver, RigProvider};
use agos_model::{
    ContentBlock, Message, MessageId, MessageSource, ModelDriver, ModelError, ModelErrorKind,
    ModelEvent, ModelInput, Provenance, ThreadId, Timestamp,
};
use bytes::Bytes;
use h2::server;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::Barrier;
use tokio::time::sleep;
use tokio_rustls::TlsAcceptor;

const CERT_DER: &[u8] = include_bytes!("../tests/fixtures/loopback-h2-cert.der");
const KEY_DER: &[u8] = include_bytes!("../tests/fixtures/loopback-h2-key.der");

fn server_tls_config() -> Arc<rustls::ServerConfig> {
    let certs = vec![CertificateDer::from(CERT_DER.to_vec())];
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(KEY_DER.to_vec()));
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("safe TLS protocol versions")
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .expect("local TLS server config");
    config.alpn_protocols = vec![b"h2".to_vec()];
    Arc::new(config)
}

fn start_server(
    short_seen: mpsc::Sender<()>,
    barrier: Arc<Barrier>,
    connections: Arc<AtomicUsize>,
) -> (u16, tokio::runtime::Runtime) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("mock server runtime builds");
    let listener = runtime.block_on(async {
        TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock server")
    });
    let port = listener.local_addr().expect("mock server address").port();
    let acceptor = TlsAcceptor::from(server_tls_config());
    runtime.spawn(run_server(
        listener,
        acceptor,
        short_seen,
        barrier,
        connections,
    ));
    (port, runtime)
}

async fn run_server(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    short_seen: mpsc::Sender<()>,
    barrier: Arc<Barrier>,
    connections: Arc<AtomicUsize>,
) {
    loop {
        let (socket, _) = match listener.accept().await {
            Ok(value) => value,
            Err(_) => continue,
        };
        let acceptor = acceptor.clone();
        let short_seen = short_seen.clone();
        let barrier = Arc::clone(&barrier);
        let connections = Arc::clone(&connections);
        tokio::spawn(async move {
            let tls = match acceptor.accept(socket).await {
                Ok(value) => value,
                Err(_) => return,
            };
            connections.fetch_add(1, Ordering::SeqCst);
            let mut connection = match server::handshake(tls).await {
                Ok(value) => value,
                Err(_) => return,
            };
            while let Some(result) = connection.accept().await {
                match result {
                    Ok((request, respond)) => {
                        let short_seen = short_seen.clone();
                        let barrier = Arc::clone(&barrier);
                        tokio::spawn(async move {
                            serve_stream(request, respond, short_seen, barrier).await;
                        });
                    }
                    Err(_) => break,
                }
            }
        });
    }
}

enum RequestKind {
    Short,
    Limited,
    Long,
}

async fn serve_stream(
    request: http::Request<h2::RecvStream>,
    mut respond: h2::server::SendResponse<Bytes>,
    short_seen: mpsc::Sender<()>,
    barrier: Arc<Barrier>,
) {
    let mut body = request.into_body();
    let mut request_bytes = Vec::new();
    while let Some(chunk) = body.data().await {
        match chunk {
            Ok(data) => {
                let len = data.len();
                request_bytes.extend_from_slice(&data);
                let _ = body.flow_control().release_capacity(len);
            }
            Err(_) => return,
        }
    }
    let request_text = String::from_utf8_lossy(&request_bytes);
    let kind = if request_text.contains("SHORT_REQUEST") {
        let _ = short_seen.send(());
        RequestKind::Short
    } else if request_text.contains("LIMITED_REQUEST") {
        RequestKind::Limited
    } else {
        RequestKind::Long
    };
    // Hold every request until the two concurrent requests share the connection.
    barrier.wait().await;
    match kind {
        RequestKind::Short => {
            let response = http::Response::builder()
                .status(200)
                .header("content-type", "text/event-stream")
                .body(())
                .expect("short response");
            let Ok(mut send) = respond.send_response(response, false) else {
                return;
            };
            for chunk in ["short0", "short1", "short2"] {
                if send
                    .send_data(Bytes::from(sse_chunk(chunk)), false)
                    .is_err()
                {
                    return;
                }
            }
            let _ = send.send_data(Bytes::from(sse_finish()), false);
            let _ = send.send_data(Bytes::from_static(b"data: [DONE]\n\n"), false);
            let _ = send.send_data(Bytes::new(), true);
        }
        RequestKind::Limited => {
            let response = http::Response::builder()
                .status(429)
                .header("content-type", "application/json")
                .body(())
                .expect("limited response");
            let Ok(mut send) = respond.send_response(response, false) else {
                return;
            };
            let _ = send.send_data(
                Bytes::from_static(br#"{"error":{"message":"slow down"}}"#),
                true,
            );
        }
        RequestKind::Long => {
            let response = http::Response::builder()
                .status(200)
                .header("content-type", "text/event-stream")
                .body(())
                .expect("long response");
            let Ok(mut send) = respond.send_response(response, false) else {
                return;
            };
            for index in 0..20 {
                sleep(Duration::from_millis(50)).await;
                let chunk = format!("long{index}|");
                if send
                    .send_data(Bytes::from(sse_chunk(&chunk)), false)
                    .is_err()
                {
                    return;
                }
            }
            let _ = send.send_data(Bytes::from(sse_finish()), false);
            let _ = send.send_data(Bytes::from_static(b"data: [DONE]\n\n"), false);
            let _ = send.send_data(Bytes::new(), true);
        }
    }
}

fn sse_chunk(content: &str) -> String {
    let payload = rig_core::serde_json::json!({
        "id": "x",
        "object": "chat.completion.chunk",
        "choices": [{"index": 0, "delta": {"content": content}, "finish_reason": null}]
    });
    format!("data: {payload}\n\n")
}

fn sse_finish() -> String {
    let payload = rig_core::serde_json::json!({
        "id": "x",
        "object": "chat.completion.chunk",
        "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]
    });
    format!("data: {payload}\n\n")
}

fn user_input(text: &str) -> ModelInput {
    ModelInput::new(vec![Message::new(
        MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c").expect("message id"),
        ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").expect("thread id"),
        MessageSource::User,
        vec![ContentBlock::text(text, Provenance::User)],
        true,
        "dedup",
        Timestamp::from_unix_millis(1),
    )])
}

#[derive(Debug)]
enum Outcome {
    Completed { deltas: String },
    Error(ModelError),
}

fn drive(driver: &RigModelDriver, text: &str) -> Outcome {
    let mut stream = driver.stream(user_input(text)).expect("stream starts");
    let mut deltas = String::new();
    loop {
        match stream.next_event() {
            Some(ModelEvent::TextDelta { delta }) => deltas.push_str(&delta),
            Some(ModelEvent::Completed { .. }) => {
                assert_eq!(stream.next_event(), None, "stream ends after Completed");
                return Outcome::Completed { deltas };
            }
            Some(ModelEvent::Error(error)) => return Outcome::Error(error),
            Some(other) => panic!("unexpected model event {other:?}"),
            None => panic!("stream ended without a terminal event"),
        }
    }
}

#[test]
fn inv_model_6_dropping_one_stream_keeps_shared_h2_connection_for_concurrent_streams() {
    // INV-MODEL-6, INV-MODEL-5: concurrent streams share the process-wide
    // reqwest client and one HTTP/2 connection; one stream completing (or
    // failing with 429) and dropping its stream must not tear down the shared
    // driver runtime or abort the other in-flight streams.
    let (short_seen_tx, short_seen_rx) = mpsc::channel();
    let barrier = Arc::new(Barrier::new(3));
    let connections = Arc::new(AtomicUsize::new(0));
    let (port, server_runtime) = start_server(
        short_seen_tx,
        Arc::clone(&barrier),
        Arc::clone(&connections),
    );

    let client = rig_reqwest::reqwest::Client::builder()
        .danger_accept_invalid_certs(true)
        .build()
        .expect("local TLS client builds");
    let driver = Arc::new(
        RigModelDriver::new_with_http_client_for_test(
            RigModelConfig::new(RigProvider::OpenAiCompatible, "test-model", "test-key")
                .with_base_url(format!("https://127.0.0.1:{port}/v1")),
            rig_reqwest::ReqwestClient::from(client),
        )
        .expect("driver config is valid"),
    );

    // The first request opens the shared HTTP/2 connection on its stream's
    // runtime and finishes early while the other two streams are in flight.
    let owner_driver = Arc::clone(&driver);
    let owner = std::thread::spawn(move || drive(&owner_driver, "SHORT_REQUEST"));
    short_seen_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("owner request reached the mock server");

    let limited_driver = Arc::clone(&driver);
    let limited = std::thread::spawn(move || drive(&limited_driver, "LIMITED_REQUEST"));
    let long_driver = Arc::clone(&driver);
    let long = std::thread::spawn(move || drive(&long_driver, "LONG_REQUEST"));

    let owner_outcome = owner.join().expect("owner thread joined");
    let limited_outcome = limited.join().expect("limited thread joined");
    let long_outcome = long.join().expect("long thread joined");

    match owner_outcome {
        Outcome::Completed { deltas } => assert_eq!(deltas, "short0short1short2"),
        Outcome::Error(error) => panic!("owner stream failed unexpectedly: {error:?}"),
    }
    match limited_outcome {
        Outcome::Error(error) => {
            assert_eq!(error.kind(), ModelErrorKind::Failed);
            assert_eq!(error.http_status(), Some(429));
            assert_eq!(error.agos_code(), Some("rate_limited"));
            assert!(error.retryable());
        }
        Outcome::Completed { .. } => panic!("limited stream unexpectedly completed"),
    }
    let expected_long: String = (0..20).map(|index| format!("long{index}|")).collect();
    match long_outcome {
        Outcome::Completed { deltas } => assert_eq!(deltas, expected_long),
        Outcome::Error(error) => {
            panic!("in-flight long stream was aborted when concurrent streams dropped: {error:?}")
        }
    }
    assert_eq!(
        connections.load(Ordering::SeqCst),
        1,
        "concurrent streams must reuse one shared HTTP/2 connection"
    );
    drop(server_runtime);
}
