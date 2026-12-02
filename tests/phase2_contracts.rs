use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use tauri_plugin_background::{
    BackgroundError, BackoffPolicy, ErrorCode, EventSink, HealthContext, HealthPolicy, HealthProbe,
    HealthReport, HealthSpec, HealthStatus, HealthTiming, LogStream, PreflightCheck, RestartPolicy,
    RunningInfo, RunningService, Service, ServiceBuilder, ServiceContext, ServiceEvent,
    ServiceFactory, ServiceId, ServiceMeta, ServiceSpec, ShutdownPolicy, StopMode, TypedFactory,
    health_probe_fn, preflight_fn,
};

#[derive(Default)]
struct RecordingSink {
    events: Mutex<Vec<ServiceEvent>>,
}

impl RecordingSink {
    fn events(&self) -> Vec<ServiceEvent> {
        self.events.lock().unwrap().clone()
    }
}

impl EventSink for RecordingSink {
    fn emit(&self, event: ServiceEvent) {
        self.events.lock().unwrap().push(event);
    }
}

fn meta(id: &str) -> ServiceMeta {
    ServiceMeta {
        id: ServiceId::new(id),
        name: id.into(),
        kind: "test".into(),
        description: None,
        tags: vec![],
    }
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

impl TestService {
    fn new(id: ServiceId) -> Self {
        Self {
            meta: ServiceMeta {
                id,
                name: "test".into(),
                kind: "test".into(),
                description: None,
                tags: vec![],
            },
        }
    }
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

#[tokio::test]
async fn preflight_closure_adapter_runs() {
    let ctx = ServiceContext::new(meta("svc"), Arc::new(RecordingSink::default()));

    let ok = preflight_fn("ok", |_ctx| async { Ok(()) });
    assert_eq!(ok.name(), "ok");
    ok.check(&ctx).await.unwrap();

    let fail = preflight_fn("fail", |_ctx| async {
        Err(BackgroundError::new(ErrorCode::PrecheckFailed, "nope"))
    });
    let err = fail.check(&ctx).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::PrecheckFailed);
}

#[tokio::test]
async fn health_probe_closure_adapter_runs() {
    let ctx = HealthContext {
        id: ServiceId::new("svc"),
        meta: meta("svc"),
        running: RunningInfo::default(),
    };

    let probe = health_probe_fn("healthy", |_ctx| async { HealthReport::healthy(123) });
    assert_eq!(probe.name(), "healthy");

    let report = probe.check(&ctx).await;
    assert_eq!(report.status, HealthStatus::Healthy);
    assert_eq!(report.checked_at, 123);
}

#[tokio::test]
async fn running_service_default_wait_is_pending() {
    let mut running = TestRunning;
    assert!(running.info().alive);

    let result = tokio::time::timeout(Duration::from_millis(20), running.wait()).await;
    assert!(result.is_err());
}

#[test]
fn typed_factory_validates_config_and_dynamic_flag() {
    #[derive(Deserialize)]
    struct Cfg {
        name: String,
    }

    let factory = TypedFactory::<Cfg, _>::new("test", |id, cfg| {
        assert_eq!(cfg.name, "x");
        Ok(ServiceSpec::new(Arc::new(TestService::new(id))))
    });

    assert_eq!(factory.kind(), "test");
    assert!(!factory.allows_dynamic_create());

    let spec = factory
        .create(ServiceId::new("a"), serde_json::json!({ "name": "x" }))
        .unwrap();
    assert_eq!(spec.service.meta().id.as_str(), "a");

    let err = factory
        .create(ServiceId::new("b"), serde_json::json!({ "wrong": 1 }))
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidConfig);

    let dynamic = TypedFactory::<Cfg, _>::new("dynamic", |id, _cfg| {
        Ok(ServiceSpec::new(Arc::new(TestService::new(id))))
    })
    .dynamic();
    assert!(dynamic.allows_dynamic_create());

    let mismatch = TypedFactory::<Cfg, _>::new("mismatch", |_id, _cfg| {
        Ok(ServiceSpec::new(Arc::new(TestService::new(
            ServiceId::new("other"),
        ))))
    });
    let err = mismatch
        .create(ServiceId::new("a"), serde_json::json!({ "name": "x" }))
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidConfig);
}

#[test]
fn service_spec_defaults_match_policy_defaults() {
    let spec = ServiceSpec::new(Arc::new(TestService::new(ServiceId::new("svc"))));

    assert!(!spec.auto_start);
    assert_eq!(spec.restart, RestartPolicy::Never);
    assert_eq!(spec.backoff, BackoffPolicy::default());
    assert_eq!(spec.max_attempts, 5);
    assert_eq!(spec.reset_after, Duration::from_secs(60));
    assert_eq!(spec.preflight_check_timeout, Duration::from_secs(5));
    assert_eq!(spec.preflight_timeout, Duration::from_secs(15));
    assert_eq!(spec.shutdown, ShutdownPolicy::default());
    assert!(spec.preflight.is_empty());
    assert!(spec.health.is_none());
}

#[test]
fn health_spec_uses_defaults_and_can_be_attached() {
    let probe = Arc::new(health_probe_fn("ok", |_ctx| async {
        HealthReport::healthy(1)
    }));
    let health = HealthSpec::new(probe);

    assert_eq!(health.policy, HealthPolicy::default());
    assert_eq!(health.timing, HealthTiming::default());

    let spec =
        ServiceSpec::new(Arc::new(TestService::new(ServiceId::new("svc")))).with_health(health);
    assert!(spec.health.is_some());
}

#[tokio::test]
async fn service_builder_builds_a_closure_service() {
    let builder = ServiceBuilder::new(meta("built"))
        .start(|_ctx| async { Ok(Box::new(TestRunning) as Box<dyn RunningService>) });
    let spec = builder.build().unwrap();
    assert_eq!(spec.service.meta().id.as_str(), "built");

    let ctx = ServiceContext::new(meta("built"), Arc::new(RecordingSink::default()));
    let running = spec.service.start(&ctx).await.unwrap();
    drop(running);
}

#[test]
fn service_builder_requires_start_closure() {
    let err = ServiceBuilder::new(meta("missing")).build().unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidConfig);
}

#[test]
fn event_sink_records_log_event() {
    let sink = RecordingSink::default();
    sink.emit(ServiceEvent::Log {
        id: ServiceId::new("svc"),
        stream: LogStream::Stdout,
        line: "hello".into(),
        timestamp: 1,
    });

    let events = sink.events();
    assert_eq!(events.len(), 1);
    match &events[0] {
        ServiceEvent::Log { line, .. } => assert_eq!(line, "hello"),
        other => panic!("unexpected event: {other:?}"),
    }
}
