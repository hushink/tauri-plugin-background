use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundConfig, BackgroundError, ErrorCode, EventSink, HealthContext, HealthProbeConfig,
    HealthStatus, PreflightCheckConfig, PreflightConfig, RunningInfo, RunningService, Service,
    ServiceConfig, ServiceContext, ServiceEvent, ServiceFactory, ServiceId, ServiceMeta,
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
                name: "Original".into(),
                kind: "test".into(),
                description: None,
                tags: vec![],
            },
        })))
    }
}

fn ctx(meta: ServiceMeta) -> ServiceContext {
    ServiceContext::new(meta, Arc::new(NoopSink))
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "tauri-plugin-background-config-{}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn background_config_has_expected_defaults() {
    let config = BackgroundConfig::default();
    assert_eq!(config.max_concurrent_starts, 8);
    assert_eq!(config.shutdown_timeout_ms, 10_000);
    assert!(config.services.is_empty());
}

#[test]
fn full_service_config_deserializes_with_defaults() {
    let config: BackgroundConfig = serde_json::from_value(serde_json::json!({
        "maxConcurrentStarts": 4,
        "shutdownTimeoutMs": 5_000,
        "services": [{
            "id": "svc",
            "kind": "test",
            "name": "Nice",
            "tags": ["a"],
            "autoStart": true,
            "config": { "foo": 1 },
            "preflight": {
                "timeoutMs": 1_000,
                "checkTimeoutMs": 500,
                "checks": [{ "type": "fileExists", "path": "C:/x" }]
            },
            "health": {
                "probe": { "type": "processAlive" },
                "failureThreshold": 2,
                "successThreshold": 1
            },
            "restart": {
                "policy": "always",
                "initialDelayMs": 100,
                "multiplier": 3.0,
                "maxDelayMs": 1_000,
                "jitter": 0.0,
                "maxAttempts": 2,
                "resetAfterMs": 5_000
            },
            "shutdown": {
                "gracefulTimeoutMs": 1_000,
                "forceTimeoutMs": 500
            }
        }]
    }))
    .unwrap();

    assert_eq!(config.max_concurrent_starts, 4);
    assert_eq!(config.shutdown_timeout_ms, 5_000);
    let service = &config.services[0];
    assert_eq!(service.id.as_str(), "svc");
    assert_eq!(service.kind, "test");
    assert_eq!(service.name.as_deref(), Some("Nice"));
    assert_eq!(service.tags.as_deref(), Some(&["a".to_string()][..]));
    assert_eq!(service.auto_start, Some(true));
    assert_eq!(service.config["foo"], 1);

    let preflight = service.preflight.as_ref().unwrap();
    assert_eq!(preflight.timeout_ms, 1_000);
    assert_eq!(preflight.check_timeout_ms, 500);
    assert!(matches!(
        preflight.checks[0],
        PreflightCheckConfig::FileExists { .. }
    ));

    let health = service.health.as_ref().unwrap();
    assert_eq!(health.failure_threshold, 2);
    assert_eq!(health.success_threshold, 1);
    assert_eq!(health.startup_timeout_ms, 30_000);
    assert_eq!(health.startup_interval_ms, 1_000);
    assert_eq!(health.interval_ms, 10_000);
    assert_eq!(health.timeout_ms, 3_000);
    assert!(matches!(
        health.probe,
        Some(HealthProbeConfig::ProcessAlive)
    ));

    let restart = service.restart.as_ref().unwrap();
    assert_eq!(restart.initial_delay_ms, 100);
    assert_eq!(restart.multiplier, 3.0);
    assert_eq!(restart.max_delay_ms, 1_000);
    assert_eq!(restart.jitter, 0.0);
    assert_eq!(restart.max_attempts, 2);
    assert_eq!(restart.reset_after_ms, 5_000);

    let shutdown = service.shutdown.as_ref().unwrap();
    assert_eq!(shutdown.graceful_timeout_ms, 1_000);
    assert_eq!(shutdown.force_timeout_ms, 500);
}

#[tokio::test]
async fn build_spec_applies_service_config_and_builtin_checks() {
    let dir = temp_dir("build");
    std::fs::write(dir.join("probe.txt"), b"ok").unwrap();

    let service: ServiceConfig = serde_json::from_value(serde_json::json!({
        "id": "svc",
        "kind": "test",
        "name": "Renamed",
        "description": "desc",
        "tags": ["alpha"],
        "autoStart": true,
        "config": { "foo": 1 },
        "preflight": {
            "timeoutMs": 1_000,
            "checkTimeoutMs": 500,
            "checks": [{ "type": "fileExists", "path": "probe.txt" }]
        },
        "health": {
            "probe": { "type": "processAlive" },
            "failureThreshold": 2,
            "successThreshold": 1
        },
        "restart": {
            "policy": "always",
            "initialDelayMs": 100,
            "multiplier": 3.0,
            "maxDelayMs": 1_000,
            "jitter": 0.0,
            "maxAttempts": 2,
            "resetAfterMs": 5_000
        },
        "shutdown": {
            "gracefulTimeoutMs": 1_000,
            "forceTimeoutMs": 500
        }
    }))
    .unwrap();

    let spec = service.build_spec(&TestFactory, Some(&dir)).unwrap();
    assert_eq!(spec.service.meta().id.as_str(), "svc");
    assert_eq!(spec.service.meta().name, "Renamed");
    assert_eq!(spec.service.meta().description.as_deref(), Some("desc"));
    assert_eq!(spec.service.meta().tags, vec!["alpha".to_string()]);
    assert!(spec.auto_start);

    assert_eq!(spec.preflight.len(), 1);
    assert_eq!(spec.preflight_timeout, Duration::from_millis(1_000));
    assert_eq!(spec.preflight_check_timeout, Duration::from_millis(500));

    let check_ctx = ctx(spec.service.meta().clone());
    spec.preflight[0].check(&check_ctx).await.unwrap();

    let health = spec.health.as_ref().unwrap();
    assert_eq!(health.policy.failure_threshold, 2);
    assert_eq!(health.policy.success_threshold, 1);
    assert_eq!(health.timing.startup_timeout, Duration::from_secs(30));
    assert_eq!(health.timing.startup_interval, Duration::from_secs(1));
    assert_eq!(health.timing.interval, Duration::from_secs(10));
    assert_eq!(health.timing.timeout, Duration::from_secs(3));

    let healthy = health
        .probe
        .check(&HealthContext {
            id: spec.service.meta().id.clone(),
            meta: spec.service.meta().clone(),
            running: RunningInfo {
                alive: true,
                ..Default::default()
            },
        })
        .await;
    assert_eq!(healthy.status, HealthStatus::Healthy);

    let unhealthy = health
        .probe
        .check(&HealthContext {
            id: spec.service.meta().id.clone(),
            meta: spec.service.meta().clone(),
            running: RunningInfo {
                alive: false,
                ..Default::default()
            },
        })
        .await;
    assert_eq!(unhealthy.status, HealthStatus::Unhealthy);

    assert_eq!(spec.restart, tauri_plugin_background::RestartPolicy::Always);
    assert_eq!(spec.backoff.initial, Duration::from_millis(100));
    assert_eq!(spec.backoff.multiplier, 3.0);
    assert_eq!(spec.backoff.max, Duration::from_millis(1_000));
    assert_eq!(spec.backoff.jitter, 0.0);
    assert_eq!(spec.max_attempts, 2);
    assert_eq!(spec.reset_after, Duration::from_secs(5));
    assert_eq!(spec.shutdown.graceful_timeout, Duration::from_millis(1_000));
    assert_eq!(spec.shutdown.force_timeout, Duration::from_millis(500));

    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn duplicate_service_ids_are_rejected() {
    let config: BackgroundConfig = serde_json::from_value(serde_json::json!({
        "services": [
            { "id": "dup", "kind": "test" },
            { "id": "dup", "kind": "test" }
        ]
    }))
    .unwrap();

    let err = config.validate().unwrap_err();
    assert_eq!(err.code, ErrorCode::DuplicateId);
}

#[test]
fn on_unhealthy_requires_a_health_probe() {
    let service: ServiceConfig = serde_json::from_value(serde_json::json!({
        "id": "svc",
        "kind": "test",
        "restart": { "policy": "onUnhealthy" }
    }))
    .unwrap();

    let err = service.build_spec(&TestFactory, None).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidConfig);
}

#[test]
fn invalid_restart_config_is_rejected() {
    let service: ServiceConfig = serde_json::from_value(serde_json::json!({
        "id": "svc",
        "kind": "test",
        "restart": {
            "policy": "always",
            "multiplier": 0.5
        }
    }))
    .unwrap();

    let err = service.build_spec(&TestFactory, None).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidConfig);
}

#[tokio::test]
async fn port_free_preflight_fails_on_occupied_port_and_passes_after_release() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let service: ServiceConfig = serde_json::from_value(serde_json::json!({
        "id": "svc",
        "kind": "test",
        "preflight": {
            "checks": [{
                "type": "portFree",
                "host": "127.0.0.1",
                "port": port
            }]
        }
    }))
    .unwrap();

    let spec = service.build_spec(&TestFactory, None).unwrap();
    let check_ctx = ctx(spec.service.meta().clone());
    let err = spec.preflight[0].check(&check_ctx).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::PrecheckFailed);

    drop(listener);
    spec.preflight[0].check(&check_ctx).await.unwrap();
}

#[tokio::test]
async fn command_available_preflight_supports_explicit_paths() {
    let exe = std::env::current_exe()
        .unwrap()
        .to_string_lossy()
        .to_string();
    let service: ServiceConfig = serde_json::from_value(serde_json::json!({
        "id": "svc",
        "kind": "test",
        "preflight": {
            "checks": [{ "type": "commandAvailable", "program": exe }]
        }
    }))
    .unwrap();

    let spec = service.build_spec(&TestFactory, None).unwrap();
    let check_ctx = ctx(spec.service.meta().clone());
    spec.preflight[0].check(&check_ctx).await.unwrap();
}

#[test]
fn http_health_probe_is_rejected_without_feature() {
    let service: ServiceConfig = serde_json::from_value(serde_json::json!({
        "id": "svc",
        "kind": "test",
        "health": {
            "probe": {
                "type": "http",
                "url": "http://127.0.0.1:1/health"
            }
        }
    }))
    .unwrap();

    let result = service.build_spec(&TestFactory, None);
    if cfg!(feature = "http-probe") {
        assert!(result.is_ok());
    } else {
        assert_eq!(result.unwrap_err().code, ErrorCode::InvalidConfig);
    }
}

#[test]
fn preflight_config_type_is_public() {
    let _ = PreflightConfig {
        timeout_ms: 1,
        check_timeout_ms: 1,
        checks: vec![],
    };
}

#[cfg(feature = "http-probe")]
#[tokio::test]
async fn http_health_probe_checks_response_status() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let mut buffer = [0_u8; 1024];
            let read = socket.read(&mut buffer).await.unwrap_or(0);
            let request = String::from_utf8_lossy(&buffer[..read]);
            let response = if request.starts_with("GET /ok") {
                "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
            } else {
                "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            };
            let _ = socket.write_all(response.as_bytes()).await;
        }
    });

    let service: ServiceConfig = serde_json::from_value(serde_json::json!({
        "id": "svc",
        "kind": "test",
        "health": {
            "probe": {
                "type": "http",
                "url": format!("http://{addr}/ok"),
                "expectedStatus": 200
            }
        }
    }))
    .unwrap();

    let spec = service.build_spec(&TestFactory, None).unwrap();
    let health = spec.health.unwrap();
    let report = health
        .probe
        .check(&HealthContext {
            id: ServiceId::new("svc"),
            meta: spec.service.meta().clone(),
            running: RunningInfo {
                alive: true,
                ..Default::default()
            },
        })
        .await;
    assert_eq!(report.status, HealthStatus::Healthy);

    let failing: ServiceConfig = serde_json::from_value(serde_json::json!({
        "id": "svc",
        "kind": "test",
        "health": {
            "probe": {
                "type": "http",
                "url": format!("http://{addr}/fail"),
                "expectedStatus": 200
            }
        }
    }))
    .unwrap();
    let failing_spec = failing.build_spec(&TestFactory, None).unwrap();
    let report = failing_spec
        .health
        .unwrap()
        .probe
        .check(&HealthContext {
            id: ServiceId::new("svc"),
            meta: failing_spec.service.meta().clone(),
            running: RunningInfo {
                alive: true,
                ..Default::default()
            },
        })
        .await;
    assert_eq!(report.status, HealthStatus::Unhealthy);
}
