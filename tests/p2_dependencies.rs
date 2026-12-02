use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundConfig, BackgroundError, ErrorCode, EventSink, ExitReason, ManagerConfig,
    RunningService, Service, ServiceConfig, ServiceContext, ServiceEvent, ServiceFactory,
    ServiceId, ServiceManager, ServiceMeta, ServicePhase, ServiceSpec, StartOutcome, StopMode,
};

struct NoopSink;

impl EventSink for NoopSink {
    fn emit(&self, _event: ServiceEvent) {}
}

#[derive(Default)]
struct OrderLog {
    order: Mutex<Vec<String>>,
    starts: Mutex<HashMap<String, u32>>,
}

impl OrderLog {
    fn push(&self, entry: impl Into<String>) {
        self.order.lock().unwrap().push(entry.into());
    }

    fn entries(&self) -> Vec<String> {
        self.order.lock().unwrap().clone()
    }

    fn starts_for(&self, id: &str) -> u32 {
        self.starts
            .lock()
            .unwrap()
            .get(id)
            .copied()
            .unwrap_or_default()
    }
}

struct OrderRunning {
    id: String,
    log: Arc<OrderLog>,
}

#[async_trait]
impl RunningService for OrderRunning {
    async fn stop(&mut self, _mode: StopMode) -> Result<(), BackgroundError> {
        self.log.push(format!("stop:{}", self.id));
        Ok(())
    }
}

struct OrderService {
    meta: ServiceMeta,
    log: Arc<OrderLog>,
    fail_start: Arc<AtomicBool>,
}

#[async_trait]
impl Service for OrderService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        _ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        let id = self.meta.id.to_string();
        *self
            .log
            .starts
            .lock()
            .unwrap()
            .entry(id.clone())
            .or_insert(0) += 1;
        self.log.push(format!("start:{id}"));

        if self.fail_start.load(Ordering::SeqCst) {
            return Err(BackgroundError::new(ErrorCode::StartFailed, "boom")
                .with_service_id(self.meta.id.clone()));
        }

        Ok(Box::new(OrderRunning {
            id,
            log: self.log.clone(),
        }))
    }
}

fn order_spec(id: &str, log: Arc<OrderLog>, depends_on: &[&str]) -> (ServiceSpec, Arc<AtomicBool>) {
    let meta = ServiceMeta {
        id: ServiceId::new(id),
        name: id.into(),
        kind: "order".into(),
        description: None,
        tags: vec![],
    };
    let fail_start = Arc::new(AtomicBool::new(false));
    let service = OrderService {
        meta,
        log,
        fail_start: fail_start.clone(),
    };
    let spec = ServiceSpec::new(Arc::new(service)).with_dependencies(
        depends_on
            .iter()
            .map(|id| ServiceId::new(*id))
            .collect::<Vec<_>>(),
    );
    (spec, fail_start)
}

fn manager() -> ServiceManager {
    ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default())
}

#[test]
fn config_parses_and_validates_dependencies() {
    let config: BackgroundConfig = serde_json::from_value(serde_json::json!({
        "services": [
            { "id": "db", "kind": "test" },
            { "id": "api", "kind": "test", "dependsOn": ["db"] }
        ]
    }))
    .unwrap();

    assert!(config.services[0].depends_on.is_empty());
    assert_eq!(
        config.services[1]
            .depends_on
            .iter()
            .map(ServiceId::as_str)
            .collect::<Vec<_>>(),
        vec!["db"]
    );
    config.validate().unwrap();
}

#[test]
fn config_rejects_missing_dependencies() {
    let config: BackgroundConfig = serde_json::from_value(serde_json::json!({
        "services": [
            { "id": "api", "kind": "test", "dependsOn": ["db"] }
        ]
    }))
    .unwrap();

    let err = config.validate().unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidConfig);
    assert_eq!(err.service_id.as_ref().map(ServiceId::as_str), Some("api"));
}

#[test]
fn config_rejects_dependency_cycles() {
    let config: BackgroundConfig = serde_json::from_value(serde_json::json!({
        "services": [
            { "id": "a", "kind": "test", "dependsOn": ["b"] },
            { "id": "b", "kind": "test", "dependsOn": ["a"] }
        ]
    }))
    .unwrap();

    let err = config.validate().unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidConfig);
}

#[test]
fn config_rejects_self_dependency() {
    let config: BackgroundConfig = serde_json::from_value(serde_json::json!({
        "services": [
            { "id": "a", "kind": "test", "dependsOn": ["a"] }
        ]
    }))
    .unwrap();

    let err = config.validate().unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidConfig);
}

#[test]
fn service_config_build_spec_carries_dependencies() {
    struct Factory;

    impl ServiceFactory for Factory {
        fn kind(&self) -> &'static str {
            "test"
        }

        fn create(
            &self,
            id: ServiceId,
            _config: serde_json::Value,
        ) -> Result<ServiceSpec, BackgroundError> {
            let meta = ServiceMeta {
                id,
                name: "test".into(),
                kind: "test".into(),
                description: None,
                tags: vec![],
            };
            Ok(ServiceSpec::new(Arc::new(OrderService {
                meta,
                log: Arc::new(OrderLog::default()),
                fail_start: Arc::new(AtomicBool::new(false)),
            })))
        }
    }

    let service: ServiceConfig = serde_json::from_value(serde_json::json!({
        "id": "api",
        "kind": "test",
        "dependsOn": ["db", "cache"]
    }))
    .unwrap();

    let spec = service.build_spec(&Factory, None).unwrap();
    assert_eq!(
        spec.depends_on
            .iter()
            .map(ServiceId::as_str)
            .collect::<Vec<_>>(),
        vec!["db", "cache"]
    );
}

#[tokio::test]
async fn starting_dependent_starts_dependencies_first() {
    let manager = manager();
    let log = Arc::new(OrderLog::default());
    let (db, _) = order_spec("db", log.clone(), &[]);
    let (api, _) = order_spec("api", log.clone(), &["db"]);
    manager.register(db).await.unwrap();
    manager.register(api).await.unwrap();

    let started = manager.start("api").await.unwrap();
    assert_eq!(started.outcome, StartOutcome::Started);
    assert_eq!(started.snapshot.phase, ServicePhase::Running);
    assert_eq!(
        manager.status("db").await.unwrap().phase,
        ServicePhase::Running
    );
    assert_eq!(log.entries(), vec!["start:db", "start:api"]);
    assert_eq!(log.starts_for("db"), 1);
}

#[tokio::test]
async fn already_running_dependency_is_not_restarted() {
    let manager = manager();
    let log = Arc::new(OrderLog::default());
    let (db, _) = order_spec("db", log.clone(), &[]);
    let (api, _) = order_spec("api", log.clone(), &["db"]);
    manager.register(db).await.unwrap();
    manager.register(api).await.unwrap();

    manager.start("db").await.unwrap();
    manager.start("api").await.unwrap();

    assert_eq!(log.entries(), vec!["start:db", "start:api"]);
    assert_eq!(log.starts_for("db"), 1);
}

#[tokio::test]
async fn auto_start_starts_transitive_dependencies() {
    let manager = manager();
    let log = Arc::new(OrderLog::default());
    let (db, _) = order_spec("db", log.clone(), &[]);
    let (cache, _) = order_spec("cache", log.clone(), &["db"]);
    let (mut api, _) = order_spec("api", log.clone(), &["cache"]);
    api.auto_start = true;
    manager.register(db).await.unwrap();
    manager.register(cache).await.unwrap();
    manager.register(api).await.unwrap();

    let results = manager.auto_start_all().await;
    assert_eq!(results.len(), 1);
    assert!(results[0].1.is_ok());
    assert_eq!(log.entries(), vec!["start:db", "start:cache", "start:api"]);
    for id in ["db", "cache", "api"] {
        assert_eq!(
            manager.status(id).await.unwrap().phase,
            ServicePhase::Running
        );
    }
}

#[tokio::test]
async fn stopping_dependency_stops_dependents_first() {
    let manager = manager();
    let log = Arc::new(OrderLog::default());
    let (db, _) = order_spec("db", log.clone(), &[]);
    let (cache, _) = order_spec("cache", log.clone(), &["db"]);
    let (api, _) = order_spec("api", log.clone(), &["cache"]);
    manager.register(db).await.unwrap();
    manager.register(cache).await.unwrap();
    manager.register(api).await.unwrap();
    manager.start("api").await.unwrap();
    log.order.lock().unwrap().clear();

    manager.stop("db").await.unwrap();

    assert_eq!(log.entries(), vec!["stop:api", "stop:cache", "stop:db"]);
    for id in ["db", "cache", "api"] {
        assert_eq!(
            manager.status(id).await.unwrap().phase,
            ServicePhase::Stopped
        );
    }
}

#[tokio::test]
async fn killing_dependency_stops_dependents_first() {
    let manager = manager();
    let log = Arc::new(OrderLog::default());
    let (db, _) = order_spec("db", log.clone(), &[]);
    let (api, _) = order_spec("api", log.clone(), &["db"]);
    manager.register(db).await.unwrap();
    manager.register(api).await.unwrap();
    manager.start("api").await.unwrap();
    log.order.lock().unwrap().clear();

    let killed = manager.kill("db").await.unwrap();

    assert_eq!(
        killed.snapshot.exit.as_ref().map(|exit| exit.reason),
        Some(ExitReason::Killed)
    );
    assert_eq!(log.entries(), vec!["stop:api", "stop:db"]);
    assert_eq!(
        manager.status("api").await.unwrap().phase,
        ServicePhase::Stopped
    );
    assert_eq!(
        manager.status("db").await.unwrap().phase,
        ServicePhase::Stopped
    );
}

#[tokio::test]
async fn missing_runtime_dependency_fails_start() {
    let manager = manager();
    let log = Arc::new(OrderLog::default());
    let (api, _) = order_spec("api", log.clone(), &["missing"]);
    manager.register(api).await.unwrap();

    let err = manager.start("api").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound);
    assert_eq!(
        err.service_id.as_ref().map(ServiceId::as_str),
        Some("missing")
    );
    assert!(log.entries().is_empty());
    assert_eq!(
        manager.status("api").await.unwrap().phase,
        ServicePhase::Stopped
    );
}

#[tokio::test]
async fn runtime_dependency_cycle_is_rejected_without_starting_anything() {
    let manager = manager();
    let log = Arc::new(OrderLog::default());
    let (a, _) = order_spec("a", log.clone(), &["b"]);
    let (b, _) = order_spec("b", log.clone(), &["a"]);
    manager.register(a).await.unwrap();
    manager.register(b).await.unwrap();

    let err = manager.start("a").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidConfig);
    assert!(log.entries().is_empty());
}

#[tokio::test]
async fn dependency_start_failure_prevents_dependent_start() {
    let manager = manager();
    let log = Arc::new(OrderLog::default());
    let (db, fail_db) = order_spec("db", log.clone(), &[]);
    let (api, _) = order_spec("api", log.clone(), &["db"]);
    fail_db.store(true, Ordering::SeqCst);
    manager.register(db).await.unwrap();
    manager.register(api).await.unwrap();

    let err = manager.start("api").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::StartFailed);
    assert_eq!(log.entries(), vec!["start:db"]);
    assert_eq!(
        manager.status("db").await.unwrap().phase,
        ServicePhase::Failed
    );
    assert_eq!(
        manager.status("api").await.unwrap().phase,
        ServicePhase::Stopped
    );
}

struct DynamicFactory;

impl ServiceFactory for DynamicFactory {
    fn kind(&self) -> &'static str {
        "dynamic"
    }

    fn allows_dynamic_create(&self) -> bool {
        true
    }

    fn create(
        &self,
        id: ServiceId,
        _config: serde_json::Value,
    ) -> Result<ServiceSpec, BackgroundError> {
        let meta = ServiceMeta {
            id,
            name: "dynamic".into(),
            kind: "dynamic".into(),
            description: None,
            tags: vec![],
        };
        Ok(ServiceSpec::new(Arc::new(OrderService {
            meta,
            log: Arc::new(OrderLog::default()),
            fail_start: Arc::new(AtomicBool::new(false)),
        })))
    }
}

#[tokio::test]
async fn remove_rejects_services_with_dependents() {
    let manager = manager();
    manager
        .register_factory(Arc::new(DynamicFactory))
        .await
        .unwrap();
    manager
        .create(ServiceId::new("db"), "dynamic", serde_json::json!({}))
        .await
        .unwrap();
    let log = Arc::new(OrderLog::default());
    let (api, _) = order_spec("api", log, &["db"]);
    manager.register(api).await.unwrap();
    manager.start("api").await.unwrap();

    let err = manager.remove("db").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Busy);

    manager.stop("api").await.unwrap();
    manager.remove("db").await.unwrap();
    assert_eq!(
        manager.status("db").await.unwrap_err().code,
        ErrorCode::NotFound
    );
}
