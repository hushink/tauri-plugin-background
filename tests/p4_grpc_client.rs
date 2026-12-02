#![cfg(feature = "grpc-client")]

use std::sync::Arc;
use std::time::Duration;

use tauri_plugin_background::{
    ErrorCode, EventSink, GrpcClientFactory, GrpcClientServiceBuilder, ManagerConfig, ServiceEvent,
    ServiceFactory, ServiceId, ServiceKey, ServiceManager, ServicePhase,
};
use tonic::transport::Channel;

struct NoopSink;

impl EventSink for NoopSink {
    fn emit(&self, _event: ServiceEvent) {}
}

static GRPC: ServiceKey<Channel> = ServiceKey::new("grpc");

async fn health_server() -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let (reporter, service) = tonic_health::server::health_reporter();
    reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let task = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming(incoming)
            .await;
    });
    (addr, task)
}

#[tokio::test]
async fn grpc_client_publishes_a_connected_channel() {
    let (addr, server) = health_server().await;
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    let spec = GrpcClientServiceBuilder::new(ServiceId::new("grpc"), format!("http://{addr}"))
        .connect_timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    assert_eq!(spec.service.meta().kind, "grpc-client");
    manager.register(spec).await.unwrap();

    let started = manager.start("grpc").await.unwrap();
    assert_eq!(started.snapshot.phase, ServicePhase::Running);

    let id = ServiceId::new("grpc");
    let channel = manager
        .typed_registry()
        .get_ready_by_id::<Channel>(&id)
        .expect("gRPC channel");
    assert!(Arc::ptr_eq(
        &manager.typed_service(&GRPC).expect("key lookup"),
        &channel
    ));

    let mut client = tonic_health::pb::health_client::HealthClient::new((*channel).clone());
    let response = client
        .check(tonic_health::pb::HealthCheckRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.status, tonic_health::ServingStatus::Serving as i32);

    manager.stop("grpc").await.unwrap();
    assert!(
        manager
            .typed_registry()
            .get_ready_by_id::<Channel>(&id)
            .is_none()
    );
    server.abort();
}

#[tokio::test]
async fn grpc_client_factory_validates_config() {
    let factory = GrpcClientFactory::new();
    let error = factory
        .create(ServiceId::new("grpc"), serde_json::json!({}))
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidConfig);

    let spec = factory
        .create(
            ServiceId::new("grpc"),
            serde_json::json!({ "endpoint": "http://127.0.0.1:1", "connectTimeoutMs": 50 }),
        )
        .unwrap();
    assert_eq!(spec.service.meta().kind, "grpc-client");
}

#[tokio::test]
async fn grpc_client_start_fails_when_the_endpoint_is_unreachable() {
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    let spec = GrpcClientServiceBuilder::new(ServiceId::new("grpc"), "http://127.0.0.1:1")
        .connect_timeout(Duration::from_millis(200))
        .build()
        .unwrap();
    manager.register(spec).await.unwrap();

    let error = manager.start("grpc").await.unwrap_err();
    assert_eq!(error.code, ErrorCode::StartFailed);
    assert!(
        manager
            .typed_registry()
            .get_ready_by_id::<Channel>(&ServiceId::new("grpc"))
            .is_none()
    );
}
