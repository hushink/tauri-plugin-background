#![cfg(feature = "observe")]

use std::sync::Arc;

use tauri_plugin_background::{
    ErrorCode, EventSink, ManagerConfig, ObserveFactory, ServiceEvent, ServiceFactory, ServiceId,
    ServiceManager, ServicePhase, StartOutcome, StopOutcome,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct NoopSink;

impl EventSink for NoopSink {
    fn emit(&self, _event: ServiceEvent) {}
}

async fn http_server(status: &'static str) -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut buffer = [0_u8; 1024];
            let _ = socket.read(&mut buffer).await;
            let response =
                format!("HTTP/1.1 {status}\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok");
            let _ = socket.write_all(response.as_bytes()).await;
        }
    });
    addr
}

#[tokio::test]
async fn observe_service_starts_when_the_backend_is_healthy() {
    let addr = http_server("200 OK").await;
    let factory = ObserveFactory::new();
    let spec = factory
        .create(
            ServiceId::new("observed"),
            serde_json::json!({
                "url": format!("http://{addr}/health"),
                "expectedStatus": 200
            }),
        )
        .unwrap();
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    manager.register(spec).await.unwrap();

    let started = manager.start("observed").await.unwrap();
    assert_eq!(started.outcome, StartOutcome::Started);
    assert_eq!(started.snapshot.phase, ServicePhase::Running);
    assert_eq!(
        started.snapshot.health,
        tauri_plugin_background::HealthStatus::Healthy
    );

    let stopped = manager.stop("observed").await.unwrap();
    assert_eq!(stopped.outcome, StopOutcome::Stopped);
}

#[tokio::test]
async fn observe_service_fails_when_the_backend_status_is_wrong() {
    let addr = http_server("503 Service Unavailable").await;
    let factory = ObserveFactory::new();
    let spec = factory
        .create(
            ServiceId::new("observed"),
            serde_json::json!({
                "url": format!("http://{addr}/health"),
                "expectedStatus": 200
            }),
        )
        .unwrap();
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    manager.register(spec).await.unwrap();

    let error = manager.start("observed").await.unwrap_err();
    assert_eq!(error.code, ErrorCode::StartFailed);
    assert_eq!(
        manager.status("observed").await.unwrap().phase,
        ServicePhase::Failed
    );
}

#[tokio::test]
async fn observe_service_rejects_invalid_urls() {
    let factory = ObserveFactory::new();
    let error = factory
        .create(
            ServiceId::new("observed"),
            serde_json::json!({ "url": "not a url" }),
        )
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidConfig);

    let error = factory
        .create(
            ServiceId::new("observed"),
            serde_json::json!({ "url": "ftp://127.0.0.1/file" }),
        )
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidConfig);
}

#[cfg(feature = "websocket-observe")]
#[tokio::test]
async fn observe_service_supports_websocket_backends() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let _ = tokio_tungstenite::accept_async(stream).await;
        }
    });

    let factory = ObserveFactory::new();
    let spec = factory
        .create(
            ServiceId::new("ws-observed"),
            serde_json::json!({ "url": format!("ws://{addr}/socket") }),
        )
        .unwrap();
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    manager.register(spec).await.unwrap();
    let started = manager.start("ws-observed").await.unwrap();
    assert_eq!(started.snapshot.phase, ServicePhase::Running);
    manager.stop("ws-observed").await.unwrap();
}
