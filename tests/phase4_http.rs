#![cfg(feature = "http")]

use std::net::SocketAddr;
use std::sync::Arc;

use axum::{Router, routing::get};
use tauri_plugin_background::{
    EventSink, HttpServiceBuilder, ManagerConfig, ServiceEvent, ServiceManager, ServiceMeta,
    ServicePhase, StopOutcome,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct NoopSink;

impl EventSink for NoopSink {
    fn emit(&self, _event: ServiceEvent) {}
}

fn meta(id: &str) -> ServiceMeta {
    ServiceMeta {
        id: id.into(),
        name: id.into(),
        kind: "http".into(),
        description: None,
        tags: vec![],
    }
}

async fn http_get(addr: &str, path: &str) -> String {
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    String::from_utf8_lossy(&response).to_string()
}

#[tokio::test]
async fn http_service_serves_default_health_and_custom_routes() {
    let spec = HttpServiceBuilder::new(meta("http"), SocketAddr::from(([127, 0, 0, 1], 0)))
        .router(|| Router::new().route("/hello", get(|| async { "hello" })))
        .build();

    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    manager.register(spec).await.unwrap();

    let started = manager.start("http").await.unwrap();
    assert_eq!(started.snapshot.phase, ServicePhase::Running);

    let addr = started.snapshot.metrics.as_ref().unwrap()["addr"]
        .as_str()
        .unwrap()
        .to_string();

    let health = http_get(&addr, "/health").await;
    assert!(health.contains("200 OK"), "{health}");
    assert!(health.contains("ok"), "{health}");

    let hello = http_get(&addr, "/hello").await;
    assert!(hello.contains("200 OK"), "{hello}");
    assert!(hello.contains("hello"), "{hello}");

    let stopped = manager.stop("http").await.unwrap();
    assert_eq!(stopped.outcome, StopOutcome::Stopped);
    assert_eq!(stopped.snapshot.phase, ServicePhase::Stopped);
}
