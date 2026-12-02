#![cfg(feature = "websocket-client")]

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tauri_plugin_background::{
    ErrorCode, EventSink, ManagerConfig, ServiceEvent, ServiceFactory, ServiceId, ServiceManager,
    ServicePhase, WebSocketClient, WebSocketClientFactory, WebSocketClientServiceBuilder,
    WebSocketEvent,
};
struct NoopSink;

impl EventSink for NoopSink {
    fn emit(&self, _event: ServiceEvent) {}
}

fn manager() -> ServiceManager {
    ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default())
}

/// The first connection is closed after a short delay; later connections echo.
async fn flaky_echo_server() -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let mut connection = 0_u32;
        while let Ok((stream, _)) = listener.accept().await {
            connection += 1;
            let first = connection == 1;
            tokio::spawn(async move {
                let Ok(mut socket) = tokio_tungstenite::accept_async(stream).await else {
                    return;
                };
                if first {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    let _ = socket.close(None).await;
                    return;
                }
                while let Some(Ok(message)) = socket.next().await {
                    if message.is_text() || message.is_binary() {
                        let _ = socket.send(message).await;
                    }
                }
            });
        }
    });
    (addr, task)
}

#[tokio::test]
async fn websocket_client_reconnects_and_round_trips_messages() {
    let (addr, server) = flaky_echo_server().await;
    let manager = manager();
    let spec = WebSocketClientServiceBuilder::new(ServiceId::new("ws"), format!("ws://{addr}"))
        .connect_timeout(Duration::from_secs(2))
        .reconnect(Duration::from_millis(20), Duration::from_millis(100))
        .build()
        .unwrap();
    assert_eq!(spec.service.meta().kind, "websocket-client");
    manager.register(spec).await.unwrap();

    let started = manager.start("ws").await.unwrap();
    assert_eq!(started.snapshot.phase, ServicePhase::Running);
    let id = ServiceId::new("ws");
    let client = manager
        .typed_registry()
        .get_ready_by_id::<WebSocketClient>(&id)
        .expect("websocket client handle");
    let mut events = client.subscribe();

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match events.recv().await {
                Ok(WebSocketEvent::Connected) => return,
                Ok(_) => {}
                Err(error) => panic!("event stream failed: {error}"),
            }
        }
    })
    .await
    .expect("the client did not reconnect");

    client.send_text("hello").await.unwrap();
    let echo = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match events.recv().await {
                Ok(WebSocketEvent::Text(text)) if text == "hello" => return text,
                Ok(_) => {}
                Err(error) => panic!("event stream failed: {error}"),
            }
        }
    })
    .await
    .expect("echo was not received");
    assert_eq!(echo, "hello");
    assert!(client.is_connected());

    manager.stop("ws").await.unwrap();
    assert!(!client.is_connected());
    server.abort();
}

#[tokio::test]
async fn websocket_client_factory_validates_config() {
    let factory = WebSocketClientFactory::new();
    let error = factory
        .create(ServiceId::new("ws"), serde_json::json!({}))
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidConfig);

    let error = factory
        .create(
            ServiceId::new("ws"),
            serde_json::json!({ "url": "http://localhost" }),
        )
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidConfig);

    let spec = factory
        .create(
            ServiceId::new("ws"),
            serde_json::json!({ "url": "ws://127.0.0.1:1", "requireInitialConnection": false }),
        )
        .unwrap();
    assert_eq!(spec.service.meta().kind, "websocket-client");
}

#[tokio::test]
async fn websocket_client_start_fails_when_initial_connection_is_required() {
    let manager = manager();
    let spec = WebSocketClientServiceBuilder::new(ServiceId::new("ws"), "ws://127.0.0.1:1")
        .connect_timeout(Duration::from_millis(200))
        .build()
        .unwrap();
    manager.register(spec).await.unwrap();

    let error = manager.start("ws").await.unwrap_err();
    assert_eq!(error.code, ErrorCode::StartFailed);
}
