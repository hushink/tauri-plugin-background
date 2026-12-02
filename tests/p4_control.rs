#![cfg(feature = "control")]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tauri_plugin_background::control_plane::{
    ControlClient, ControlServer, ControlServerHandle, control_endpoint_path,
};
use tauri_plugin_background::{
    BackgroundError, ControlConfig, ErrorCode, EventSink, ManagerConfig, RunningService, Service,
    ServiceContext, ServiceEvent, ServiceId, ServiceManager, ServiceMeta, ServicePhase,
    ServiceSpec, StopMode,
};

struct NoopSink;

impl EventSink for NoopSink {
    fn emit(&self, _event: ServiceEvent) {}
}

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

fn temp_registry(name: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "tauri-plugin-background-control-{}-{name}-{nonce}.json",
        std::process::id()
    ))
}

async fn manager_with_service() -> ServiceManager {
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    let spec = ServiceSpec::new(Arc::new(TestService {
        meta: ServiceMeta {
            id: ServiceId::new("svc"),
            name: "svc".into(),
            kind: "test".into(),
            description: None,
            tags: vec![],
        },
    }));
    manager.register(spec).await.unwrap();
    manager
}

fn control_config() -> ControlConfig {
    ControlConfig {
        enabled: Some(true),
        bind: Some("127.0.0.1:0".into()),
        stale_after_ms: 5_000,
        heartbeat_ms: 100,
    }
}

async fn server(manager: &ServiceManager, registry: &PathBuf) -> ControlServerHandle {
    ControlServer::start(manager.clone(), registry, control_config())
        .await
        .unwrap()
}

#[tokio::test]
async fn control_client_authenticates_and_controls_services() {
    let registry = temp_registry("roundtrip");
    let manager = manager_with_service().await;
    let server = server(&manager, &registry).await;

    let control_path = control_endpoint_path(&registry);
    assert!(control_path.exists());

    let client = ControlClient::discover(&registry).unwrap();
    assert_eq!(client.list().await.unwrap()[0].meta.id.as_str(), "svc");
    assert_eq!(
        client.start("svc").await.unwrap().snapshot.phase,
        ServicePhase::Running
    );
    assert_eq!(
        client.status("svc").await.unwrap().phase,
        ServicePhase::Running
    );
    let metrics = client.metrics_text().await.unwrap();
    assert!(metrics.contains("background_service_up{service=\"svc\"} 1"));
    assert!(metrics.contains("background_service_restart_attempt{service=\"svc\"} 0"));
    client.stop("svc").await.unwrap();
    assert_eq!(
        client.status("svc").await.unwrap().phase,
        ServicePhase::Stopped
    );

    let mut endpoint = client.endpoint().clone();
    endpoint.token = "wrong-token".into();
    let unauthorized = ControlClient::from_endpoint(endpoint).unwrap();
    let error = unauthorized.list().await.unwrap_err();
    assert_eq!(error.code, ErrorCode::PermissionDenied);

    server.shutdown().await;
    assert!(!control_path.exists());
    assert!(ControlClient::discover(&registry).is_err());
}

#[tokio::test]
async fn control_server_rejects_a_second_live_owner() {
    let registry = temp_registry("owner");
    let manager = manager_with_service().await;
    let first = server(&manager, &registry).await;

    let error = ControlServer::start(manager, &registry, control_config())
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Busy);

    first.shutdown().await;
}

#[tokio::test]
async fn control_discovery_rejects_stale_endpoints() {
    let registry = temp_registry("stale");
    let manager = manager_with_service().await;
    let server = ControlServer::start(
        manager,
        &registry,
        ControlConfig {
            enabled: Some(true),
            bind: Some("127.0.0.1:0".into()),
            stale_after_ms: 120_000,
            heartbeat_ms: 60_000,
        },
    )
    .await
    .unwrap();
    let control_path = control_endpoint_path(&registry);

    let mut endpoint = ControlClient::discover(&registry)
        .unwrap()
        .endpoint()
        .clone();
    endpoint.updated_at = 1;
    let content = serde_json::to_string_pretty(&endpoint).unwrap();
    std::fs::write(&control_path, content).unwrap();

    let error = ControlClient::discover(&registry).unwrap_err();
    assert_eq!(error.code, ErrorCode::NotFound);

    server.shutdown().await;
    let _ = std::fs::remove_file(control_path);
}

#[test]
fn control_config_requires_a_loopback_bind_address() {
    let mut config = control_config();
    config.bind = Some("0.0.0.0:9999".into());
    let background = tauri_plugin_background::BackgroundConfig {
        control: Some(config),
        ..Default::default()
    };
    let error = background.validate().unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidConfig);
}

#[tokio::test]
async fn control_plane_start_is_clean_when_disabled() {
    let registry = temp_registry("disabled");
    let manager = manager_with_service().await;
    let mut config = control_config();
    config.enabled = Some(false);
    assert!(
        ControlServer::start(manager, &registry, config)
            .await
            .is_err()
    );
}
