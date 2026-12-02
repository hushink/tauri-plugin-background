use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, ErrorCode, RunningService, Service, ServiceConfig, ServiceContext,
    ServiceFactory, ServiceId, ServiceMeta, ServiceSpec, StopMode,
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

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "tauri-plugin-background-preflight-{}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

async fn run_preflight(
    service_json: serde_json::Value,
    resource_dir: Option<&std::path::Path>,
) -> Result<(), BackgroundError> {
    let service: ServiceConfig = serde_json::from_value(service_json).unwrap();
    let spec = service.build_spec(&TestFactory, resource_dir).unwrap();
    let meta = spec.service.meta().clone();
    let ctx = ServiceContext::new(meta, Arc::new(NoopSink));
    for check in &spec.preflight {
        check.check(&ctx).await?;
    }
    Ok(())
}

struct NoopSink;

impl tauri_plugin_background::EventSink for NoopSink {
    fn emit(&self, _event: tauri_plugin_background::ServiceEvent) {}
}

#[tokio::test]
async fn dir_exists_preflight_supports_relative_and_absolute_paths() {
    let dir = temp_dir("dirs");
    let nested = dir.join("nested");
    std::fs::create_dir_all(&nested).unwrap();

    let service = serde_json::json!({
        "id": "svc",
        "kind": "test",
        "preflight": {
            "checks": [{ "type": "dirExists", "path": "nested" }]
        }
    });
    run_preflight(service, Some(&dir)).await.unwrap();

    let missing = serde_json::json!({
        "id": "svc",
        "kind": "test",
        "preflight": {
            "checks": [{ "type": "dirExists", "path": "missing" }]
        }
    });
    let error = run_preflight(missing, Some(&dir)).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::PrecheckFailed);

    let absolute = serde_json::json!({
        "id": "svc",
        "kind": "test",
        "preflight": {
            "checks": [{ "type": "dirExists", "path": nested }]
        }
    });
    run_preflight(absolute, None).await.unwrap();

    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn env_preflight_checks_presence_and_optional_value() {
    let path = std::env::var("PATH").unwrap_or_default();
    assert!(!path.is_empty());

    let present = serde_json::json!({
        "id": "svc",
        "kind": "test",
        "preflight": {
            "checks": [{ "type": "env", "name": "PATH" }]
        }
    });
    run_preflight(present, None).await.unwrap();

    let matching = serde_json::json!({
        "id": "svc",
        "kind": "test",
        "preflight": {
            "checks": [{ "type": "env", "name": "PATH", "value": path }]
        }
    });
    run_preflight(matching, None).await.unwrap();

    let mismatch = serde_json::json!({
        "id": "svc",
        "kind": "test",
        "preflight": {
            "checks": [{ "type": "env", "name": "PATH", "value": "definitely-not-the-path" }]
        }
    });
    let error = run_preflight(mismatch, None).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::PrecheckFailed);

    let missing = serde_json::json!({
        "id": "svc",
        "kind": "test",
        "preflight": {
            "checks": [{ "type": "env", "name": "BACKGROUND_PREFLIGHT_MISSING_VAR" }]
        }
    });
    let error = run_preflight(missing, None).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::PrecheckFailed);
}
