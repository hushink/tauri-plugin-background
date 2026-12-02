use std::sync::Arc;

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, ErrorCode, RunningService, ServiceConfig, ServiceContext, ServiceFactory,
    ServiceId, ServiceMeta, ServiceSpec, StopMode,
};

struct DummyRunning;

#[async_trait]
impl RunningService for DummyRunning {
    async fn stop(&mut self, _mode: StopMode) -> Result<(), BackgroundError> {
        Ok(())
    }
}

struct FakeFactory;

impl ServiceFactory for FakeFactory {
    fn kind(&self) -> &'static str {
        "fake"
    }

    fn create(
        &self,
        id: ServiceId,
        _config: serde_json::Value,
    ) -> Result<ServiceSpec, BackgroundError> {
        let meta = ServiceMeta::new(id, "fake", "fake");
        let mut spec = ServiceSpec::new(Arc::new(FakeService { meta }));
        spec.auto_start = false;
        Ok(spec)
    }
}

struct FakeService {
    meta: ServiceMeta,
}

#[async_trait]
impl tauri_plugin_background::Service for FakeService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        _ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        Ok(Box::new(DummyRunning))
    }
}

fn service_with_health(health: serde_json::Value) -> ServiceConfig {
    serde_json::from_value(serde_json::json!({
        "id": "svc",
        "kind": "fake",
        "config": {},
        "health": health
    }))
    .unwrap()
}

#[test]
fn startup_and_readiness_probes_are_built_from_config() {
    let service = service_with_health(serde_json::json!({
        "probe": { "type": "processAlive" },
        "startupProbe": { "type": "processAlive" },
        "readinessProbe": { "type": "processAlive" },
        "startupTimeoutMs": 500,
        "intervalMs": 20
    }));

    let spec = service.build_spec(&FakeFactory, None).unwrap();
    let health = spec.health.as_ref().expect("health spec");
    assert!(health.readiness_probe().is_some());
    assert_eq!(health.timing.startup_timeout.as_millis(), 500);
    assert_eq!(health.timing.interval.as_millis(), 20);
}

#[test]
fn extra_probes_require_a_base_probe() {
    let service = service_with_health(serde_json::json!({
        "startupProbe": { "type": "processAlive" }
    }));

    let error = service.build_spec(&FakeFactory, None).unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidConfig);
}

#[test]
fn extra_probes_must_not_be_none() {
    let service = service_with_health(serde_json::json!({
        "probe": { "type": "processAlive" },
        "readinessProbe": { "type": "none" }
    }));

    let error = service.build_spec(&FakeFactory, None).unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidConfig);
}
