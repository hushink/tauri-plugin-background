use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, ErrorCode, EventSink, ManagerConfig, RunningService, ServiceBuilder,
    ServiceContext, ServiceEvent, ServiceId, ServiceManager, ServiceMeta, ServicePhase,
    ServiceSpec, StopMode,
};

struct NoopSink;

impl EventSink for NoopSink {
    fn emit(&self, _event: ServiceEvent) {}
}

struct DummyRunning {
    id: String,
}

#[async_trait]
impl RunningService for DummyRunning {
    async fn stop(&mut self, _mode: StopMode) -> Result<(), BackgroundError> {
        Ok(())
    }

    fn info(&self) -> tauri_plugin_background::RunningInfo {
        tauri_plugin_background::RunningInfo {
            pid: Some(1),
            started_at: None,
            metrics: Some(serde_json::json!({ "id": self.id })),
            alive: true,
        }
    }
}

fn fake_spec(
    id: &str,
    name: &str,
    auto_start: bool,
    depends_on: &[&str],
) -> (ServiceSpec, Arc<AtomicU32>) {
    let meta = ServiceMeta {
        id: ServiceId::new(id),
        name: name.into(),
        kind: "fake".into(),
        description: None,
        tags: vec![],
    };
    let starts = Arc::new(AtomicU32::new(0));
    let counter = starts.clone();
    let service_id = id.to_string();
    let spec = ServiceBuilder::new(meta)
        .auto_start(auto_start)
        .dependencies(depends_on.iter().map(|id| ServiceId::new(*id)).collect())
        .start(move |_ctx: ServiceContext| {
            let counter = counter.clone();
            let service_id = service_id.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(Box::new(DummyRunning { id: service_id }) as Box<dyn RunningService>)
            }
        })
        .build()
        .unwrap();
    (spec, starts)
}

fn manager() -> ServiceManager {
    ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default())
}

#[tokio::test]
async fn apply_adds_updates_and_removes_managed_services() {
    let manager = manager();
    let (v1, _) = fake_spec("svc", "v1", false, &[]);
    let snapshots = manager.apply_changes(vec![v1], vec![]).await.unwrap();
    assert_eq!(snapshots.len(), 1);
    assert_eq!(manager.status("svc").await.unwrap().meta.name, "v1");

    let (v2, _) = fake_spec("svc", "v2", false, &[]);
    let (added, _) = fake_spec("added", "added", false, &[]);
    manager
        .apply_changes(vec![v2, added], vec![])
        .await
        .unwrap();
    assert_eq!(manager.status("svc").await.unwrap().meta.name, "v2");
    assert_eq!(
        manager.status("added").await.unwrap().phase,
        ServicePhase::Stopped
    );

    manager
        .apply_changes(vec![], vec![ServiceId::new("added")])
        .await
        .unwrap();
    assert_eq!(
        manager.status("added").await.unwrap_err().code,
        ErrorCode::NotFound
    );
}

#[tokio::test]
async fn apply_rejects_static_services() {
    let manager = manager();
    let (static_spec, _) = fake_spec("static", "static", false, &[]);
    manager.register(static_spec).await.unwrap();

    let (replacement, _) = fake_spec("static", "replacement", false, &[]);
    let err = manager
        .apply_changes(vec![replacement], vec![])
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidConfig);

    let err = manager
        .apply_changes(vec![], vec![ServiceId::new("static")])
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidConfig);
}

#[tokio::test]
async fn apply_restarts_active_services_and_their_dependents() {
    let manager = manager();
    let (db, db_starts) = fake_spec("db", "db-v1", false, &[]);
    let (api, api_starts) = fake_spec("api", "api", false, &["db"]);
    manager.apply_changes(vec![db, api], vec![]).await.unwrap();
    manager.start("api").await.unwrap();
    assert_eq!(db_starts.load(Ordering::SeqCst), 1);
    assert_eq!(api_starts.load(Ordering::SeqCst), 1);

    let (new_db, new_db_starts) = fake_spec("db", "db-v2", false, &[]);
    manager.apply_changes(vec![new_db], vec![]).await.unwrap();

    assert_eq!(manager.status("db").await.unwrap().meta.name, "db-v2");
    assert_eq!(
        manager.status("db").await.unwrap().phase,
        ServicePhase::Running
    );
    assert_eq!(
        manager.status("api").await.unwrap().phase,
        ServicePhase::Running
    );
    assert_eq!(db_starts.load(Ordering::SeqCst), 1);
    assert_eq!(new_db_starts.load(Ordering::SeqCst), 1);
    assert_eq!(api_starts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn apply_starts_new_auto_start_services() {
    let manager = manager();
    let (auto, _) = fake_spec("auto", "auto", true, &[]);
    manager.apply_changes(vec![auto], vec![]).await.unwrap();
    assert_eq!(
        manager.status("auto").await.unwrap().phase,
        ServicePhase::Running
    );
}

#[tokio::test]
async fn apply_rejects_duplicate_upsert_ids() {
    let manager = manager();
    let (one, _) = fake_spec("dup", "one", false, &[]);
    let (two, _) = fake_spec("dup", "two", false, &[]);
    let err = manager
        .apply_changes(vec![one, two], vec![])
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::DuplicateId);
}
