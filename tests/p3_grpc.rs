#![cfg(feature = "grpc-probe")]

use std::sync::Arc;

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, HealthContext, HealthStatus, RunningInfo, RunningService, Service,
    ServiceConfig, ServiceContext, ServiceFactory, ServiceId, ServiceMeta, ServiceSpec, StopMode,
};

struct TestRunning;

#[async_trait]
impl RunningService for TestRunning {
    async fn stop(&mut self, _mode: StopMode) -> Result<(), BackgroundError> {
        Ok(())
    }
}

struct TestService {
    meta: ServiceMeta,
}

#[async_trait]
impl Service for TestService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        _ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        Ok(Box::new(TestRunning))
    }
}

struct TestFactory;

impl ServiceFactory for TestFactory {
    fn kind(&self) -> &'static str {
        "test"
    }

    fn create(
        &self,
        id: ServiceId,
        _config: serde_json::Value,
    ) -> Result<ServiceSpec, BackgroundError> {
        Ok(ServiceSpec::new(Arc::new(TestService {
            meta: ServiceMeta {
                id,
                name: "Test".into(),
                kind: "test".into(),
                description: None,
                tags: vec![],
            },
        })))
    }
}

async fn health_server(
    service_name: Option<&str>,
    serving: bool,
) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let (reporter, service) = tonic_health::server::health_reporter();
    reporter
        .set_service_status(
            service_name.unwrap_or(""),
            if serving {
                tonic_health::ServingStatus::Serving
            } else {
                tonic_health::ServingStatus::NotServing
            },
        )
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

async fn probe(url: String, service: Option<&str>) -> tauri_plugin_background::HealthReport {
    let config: ServiceConfig = serde_json::from_value(serde_json::json!({
        "id": "grpc",
        "kind": "test",
        "health": {
            "probe": {
                "type": "grpc",
                "url": url,
                "service": service,
                "timeoutMs": 2_000
            }
        }
    }))
    .unwrap();
    let spec = config.build_spec(&TestFactory, None).unwrap();
    let probe = spec.health.unwrap().probe;
    probe
        .check(&HealthContext {
            id: ServiceId::new("grpc"),
            meta: spec.service.meta().clone(),
            running: RunningInfo::default(),
        })
        .await
}

#[tokio::test]
async fn grpc_health_probe_reports_serving_and_not_serving() {
    let (addr, task) = health_server(None, true).await;
    let report = probe(format!("http://{addr}"), None).await;
    assert_eq!(report.status, HealthStatus::Healthy);

    let (addr, task_not_serving) = health_server(None, false).await;
    let report = probe(format!("http://{addr}"), None).await;
    assert_eq!(report.status, HealthStatus::Unhealthy);

    task.abort();
    task_not_serving.abort();
}

#[tokio::test]
async fn grpc_health_probe_supports_named_services() {
    let (addr, task) = health_server(Some("yolo.Inference"), true).await;
    let report = probe(format!("http://{addr}"), Some("yolo.Inference")).await;
    assert_eq!(report.status, HealthStatus::Healthy);
    task.abort();
}

#[tokio::test]
async fn grpc_health_probe_reports_unreachable_servers() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let report = probe(format!("http://{addr}"), None).await;
    assert_eq!(report.status, HealthStatus::Unhealthy);
}

#[test]
fn grpc_health_probe_config_uses_camel_case_fields() {
    let config: tauri_plugin_background::HealthProbeConfig =
        serde_json::from_value(serde_json::json!({
            "type": "grpc",
            "url": "http://127.0.0.1:50051",
            "service": "yolo.Inference",
            "timeoutMs": 1500
        }))
        .unwrap();
    assert!(matches!(
        config,
        tauri_plugin_background::HealthProbeConfig::Grpc {
            timeout_ms: 1500,
            ..
        }
    ));
}
