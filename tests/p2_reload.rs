use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, ErrorCode, EventSink, ManagerConfig, RunningService, Service, ServiceContext,
    ServiceEvent, ServiceFactory, ServiceId, ServiceManager, ServiceMeta, ServicePhase,
    ServiceSpec, StopMode,
};

struct NoopSink;

impl EventSink for NoopSink {
    fn emit(&self, _event: ServiceEvent) {}
}

#[derive(Default)]
struct Log {
    entries: Mutex<Vec<String>>,
}

impl Log {
    fn push(&self, entry: impl Into<String>) {
        self.entries.lock().unwrap().push(entry.into());
    }

    fn entries(&self) -> Vec<String> {
        self.entries.lock().unwrap().clone()
    }
}

struct LoggedRunning {
    id: String,
    name: String,
    log: Arc<Log>,
}

#[async_trait]
impl RunningService for LoggedRunning {
    async fn stop(&mut self, _mode: StopMode) -> Result<(), BackgroundError> {
        self.log.push(format!("stop:{}:{}", self.id, self.name));
        Ok(())
    }
}

struct LoggedService {
    meta: ServiceMeta,
    log: Arc<Log>,
}

#[async_trait]
impl Service for LoggedService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        _ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        self.log
            .push(format!("start:{}:{}", self.meta.id, self.meta.name));
        Ok(Box::new(LoggedRunning {
            id: self.meta.id.to_string(),
            name: self.meta.name.clone(),
            log: self.log.clone(),
        }))
    }
}

fn spec(id: &str, name: &str, log: Arc<Log>, depends_on: &[&str]) -> ServiceSpec {
    let meta = ServiceMeta {
        id: ServiceId::new(id),
        name: name.into(),
        kind: "logged".into(),
        description: None,
        tags: vec![],
    };
    ServiceSpec::new(Arc::new(LoggedService { meta, log })).with_dependencies(
        depends_on
            .iter()
            .map(|id| ServiceId::new(*id))
            .collect::<Vec<_>>(),
    )
}

fn manager() -> ServiceManager {
    ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default())
}

#[tokio::test]
async fn reload_running_service_stops_old_and_starts_new() {
    let manager = manager();
    let log = Arc::new(Log::default());
    manager
        .register(spec("svc", "v1", log.clone(), &[]))
        .await
        .unwrap();
    manager.start("svc").await.unwrap();

    let snapshot = manager
        .reload("svc", spec("svc", "v2", log.clone(), &[]))
        .await
        .unwrap();

    assert_eq!(snapshot.meta.name, "v2");
    assert_eq!(snapshot.phase, ServicePhase::Running);
    assert_eq!(
        log.entries(),
        vec!["start:svc:v1", "stop:svc:v1", "start:svc:v2"]
    );
}

#[tokio::test]
async fn reload_stopped_service_does_not_start_it() {
    let manager = manager();
    let log = Arc::new(Log::default());
    manager
        .register(spec("svc", "v1", log.clone(), &[]))
        .await
        .unwrap();

    let snapshot = manager
        .reload("svc", spec("svc", "v2", log.clone(), &[]))
        .await
        .unwrap();

    assert_eq!(snapshot.meta.name, "v2");
    assert_eq!(snapshot.phase, ServicePhase::Stopped);
    assert!(log.entries().is_empty());
}

#[tokio::test]
async fn reload_rejects_id_mismatch() {
    let manager = manager();
    let log = Arc::new(Log::default());
    manager
        .register(spec("svc", "v1", log.clone(), &[]))
        .await
        .unwrap();

    let err = manager
        .reload("svc", spec("other", "v2", log, &[]))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidConfig);
    assert_eq!(
        manager.status("svc").await.unwrap().meta.name.as_str(),
        "v1"
    );
}

#[tokio::test]
async fn reload_unknown_service_returns_not_found() {
    let manager = manager();
    let log = Arc::new(Log::default());

    let err = manager
        .reload("missing", spec("missing", "v2", log, &[]))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound);
}

#[tokio::test]
async fn reload_rejects_active_dependents() {
    let manager = manager();
    let log = Arc::new(Log::default());
    manager
        .register(spec("db", "db-v1", log.clone(), &[]))
        .await
        .unwrap();
    manager
        .register(spec("api", "api", log.clone(), &["db"]))
        .await
        .unwrap();
    manager.start("api").await.unwrap();

    let err = manager
        .reload("db", spec("db", "db-v2", log.clone(), &[]))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Busy);
    assert_eq!(
        manager.status("db").await.unwrap().meta.name.as_str(),
        "db-v1"
    );
    assert_eq!(
        manager.status("db").await.unwrap().phase,
        ServicePhase::Running
    );
    assert_eq!(
        manager.status("api").await.unwrap().phase,
        ServicePhase::Running
    );
}

struct ConfigurableFactory {
    log: Arc<Log>,
}

impl ServiceFactory for ConfigurableFactory {
    fn kind(&self) -> &'static str {
        "configurable"
    }

    fn allows_dynamic_create(&self) -> bool {
        true
    }

    fn create(
        &self,
        id: ServiceId,
        config: serde_json::Value,
    ) -> Result<ServiceSpec, BackgroundError> {
        let name = config["name"].as_str().unwrap_or("v1");
        Ok(spec(id.as_str(), name, self.log.clone(), &[]))
    }
}

#[tokio::test]
async fn reload_from_factory_replaces_config_and_preserves_dynamic_flag() {
    let manager = manager();
    let log = Arc::new(Log::default());
    manager
        .register_factory(Arc::new(ConfigurableFactory { log: log.clone() }))
        .await
        .unwrap();
    manager
        .create(
            ServiceId::new("svc"),
            "configurable",
            serde_json::json!({ "name": "v1" }),
        )
        .await
        .unwrap();
    manager.start("svc").await.unwrap();

    let snapshot = manager
        .reload_from_factory(
            ServiceId::new("svc"),
            "configurable",
            serde_json::json!({ "name": "v2" }),
        )
        .await
        .unwrap();
    assert_eq!(snapshot.meta.name, "v2");
    assert_eq!(snapshot.phase, ServicePhase::Running);
    assert_eq!(
        log.entries(),
        vec!["start:svc:v1", "stop:svc:v1", "start:svc:v2"]
    );

    manager.remove("svc").await.unwrap();
    assert_eq!(
        manager.status("svc").await.unwrap_err().code,
        ErrorCode::NotFound
    );
}

#[tokio::test]
async fn reload_from_unknown_kind_returns_unknown_kind() {
    let manager = manager();
    manager
        .register(spec("svc", "v1", Arc::new(Log::default()), &[]))
        .await
        .unwrap();

    let err = manager
        .reload_from_factory(ServiceId::new("svc"), "missing-kind", serde_json::json!({}))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::UnknownKind);
}
