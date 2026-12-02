use std::sync::Arc;

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundConfig, BackgroundError, ErrorCode, EventSink, ManagerConfig, RunningService,
    ServiceBuilder, ServiceContext, ServiceEvent, ServiceManager, ServiceMeta, StopMode,
};

struct NoopSink;

impl EventSink for NoopSink {
    fn emit(&self, _event: ServiceEvent) {}
}

struct DummyRunning;

#[async_trait]
impl RunningService for DummyRunning {
    async fn stop(&mut self, _mode: StopMode) -> Result<(), BackgroundError> {
        Ok(())
    }
}

fn spec(id: &str) -> tauri_plugin_background::ServiceSpec {
    ServiceBuilder::new(ServiceMeta::new(id, id, "test"))
        .start(|_ctx: ServiceContext| async {
            Ok(Box::new(DummyRunning) as Box<dyn RunningService>)
        })
        .build()
        .unwrap()
}

#[tokio::test]
async fn manager_enforces_the_configured_service_limit() {
    let manager = ServiceManager::new(
        Arc::new(NoopSink),
        ManagerConfig {
            max_services: 1,
            ..ManagerConfig::default()
        },
    );
    manager.register(spec("one")).await.unwrap();
    let error = manager.register(spec("two")).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::LimitExceeded);
    assert_eq!(error.service_id.as_ref().map(|id| id.as_str()), Some("two"));
}

#[test]
fn config_parses_and_validates_resource_limits() {
    let config: BackgroundConfig = serde_json::from_value(serde_json::json!({
        "maxServices": 12,
        "maxConcurrentStarts": 3
    }))
    .unwrap();
    assert_eq!(config.max_services, 12);
    config.validate().unwrap();

    let invalid: BackgroundConfig = serde_json::from_value(serde_json::json!({
        "maxServices": 0
    }))
    .unwrap();
    assert_eq!(
        invalid.validate().unwrap_err().code,
        ErrorCode::InvalidConfig
    );
}
