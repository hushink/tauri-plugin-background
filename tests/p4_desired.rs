use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, DesiredState, ErrorCode, EventSink, FileStateStore, ManagerConfig,
    RunningService, ServiceBuilder, ServiceContext, ServiceEvent, ServiceId, ServiceManager,
    ServiceMeta, ServicePhase, StatePersistence, StopMode,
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

fn fake_spec(
    id: &str,
    name: &str,
    auto_start: bool,
    fail: Arc<AtomicBool>,
) -> (tauri_plugin_background::ServiceSpec, Arc<AtomicU32>) {
    let meta = ServiceMeta {
        id: ServiceId::new(id),
        name: name.into(),
        kind: "fake".into(),
        description: None,
        tags: vec![],
    };
    let starts = Arc::new(AtomicU32::new(0));
    let counter = starts.clone();
    let spec = ServiceBuilder::new(meta)
        .auto_start(auto_start)
        .start(move |_ctx: ServiceContext| {
            let counter = counter.clone();
            let fail = fail.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                if fail.load(Ordering::SeqCst) {
                    return Err(BackgroundError::new(
                        ErrorCode::StartFailed,
                        "intentional start failure",
                    ));
                }
                Ok(Box::new(DummyRunning) as Box<dyn RunningService>)
            }
        })
        .build()
        .unwrap();
    (spec, starts)
}

fn ok_spec(
    id: &str,
    name: &str,
    auto_start: bool,
) -> (tauri_plugin_background::ServiceSpec, Arc<AtomicU32>) {
    fake_spec(id, name, auto_start, Arc::new(AtomicBool::new(false)))
}

fn temp_path(name: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "tauri-plugin-background-desired-{}-{name}-{nonce}.json",
        std::process::id()
    ))
}

fn manager_with_state(path: &PathBuf) -> ServiceManager {
    let store: Arc<dyn StatePersistence> = Arc::new(FileStateStore::new(path));
    ServiceManager::new_with_state(Arc::new(NoopSink), ManagerConfig::default(), Some(store))
        .unwrap()
}

#[test]
fn file_state_store_round_trips_desired_states_without_losing_disabled_ids() {
    let path = temp_path("store");
    let store = FileStateStore::new(path.clone());
    let mut disabled = std::collections::HashSet::new();
    disabled.insert(ServiceId::new("disabled"));

    let mut desired = HashMap::new();
    desired.insert(ServiceId::new("alpha"), DesiredState::Running);
    desired.insert(ServiceId::new("beta"), DesiredState::Stopped);

    store.save(&disabled).unwrap();
    store.save_desired(&desired).unwrap();

    assert_eq!(store.load().unwrap(), disabled);
    assert_eq!(store.load_desired().unwrap(), desired);

    let _ = std::fs::remove_file(path);
}

#[tokio::test]
async fn desired_running_is_restored_by_auto_start_all() {
    let path = temp_path("restore");
    let first = manager_with_state(&path);
    let (spec, _) = ok_spec("svc", "svc", false);
    first.register(spec).await.unwrap();
    first.start("svc").await.unwrap();
    first.shutdown().await;

    let reopened = manager_with_state(&path);
    let (spec, starts) = ok_spec("svc", "svc", false);
    reopened.register(spec).await.unwrap();

    let results = reopened.auto_start_all().await;
    assert_eq!(results.len(), 1);
    assert!(results[0].1.is_ok());
    assert_eq!(starts.load(Ordering::SeqCst), 1);
    assert_eq!(
        reopened.status("svc").await.unwrap().phase,
        ServicePhase::Running
    );

    let _ = std::fs::remove_file(path);
}

#[tokio::test]
async fn an_explicit_stop_overrides_auto_start_on_the_next_launch() {
    let path = temp_path("stop");
    let first = manager_with_state(&path);
    let (spec, _) = ok_spec("svc", "svc", true);
    first.register(spec).await.unwrap();
    first.start("svc").await.unwrap();
    first.stop("svc").await.unwrap();
    first.shutdown().await;

    let reopened = manager_with_state(&path);
    let (spec, starts) = ok_spec("svc", "svc", true);
    reopened.register(spec).await.unwrap();

    assert!(reopened.auto_start_all().await.is_empty());
    assert_eq!(starts.load(Ordering::SeqCst), 0);
    assert_eq!(
        reopened.status("svc").await.unwrap().phase,
        ServicePhase::Stopped
    );

    let _ = std::fs::remove_file(path);
}

#[tokio::test]
async fn graceful_shutdown_preserves_the_desired_running_state() {
    let path = temp_path("shutdown");
    let first = manager_with_state(&path);
    let (spec, _) = ok_spec("svc", "svc", false);
    first.register(spec).await.unwrap();
    first.start("svc").await.unwrap();
    first.shutdown().await;

    let reopened = manager_with_state(&path);
    let (spec, starts) = ok_spec("svc", "svc", false);
    reopened.register(spec).await.unwrap();
    reopened.auto_start_all().await;
    assert_eq!(starts.load(Ordering::SeqCst), 1);

    let _ = std::fs::remove_file(path);
}

#[tokio::test]
async fn apply_changes_rolls_back_the_previous_definition_when_the_new_one_fails() {
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    let (v1, v1_starts) = ok_spec("svc", "v1", false);
    manager.apply_changes(vec![v1], vec![]).await.unwrap();
    manager.start("svc").await.unwrap();
    assert_eq!(
        manager.status("svc").await.unwrap().meta.name.as_str(),
        "v1"
    );

    let fail = Arc::new(AtomicBool::new(true));
    let (v2, _) = fake_spec("svc", "v2", false, fail);
    let error = manager.apply_changes(vec![v2], vec![]).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::StartFailed);

    let snapshot = manager.status("svc").await.unwrap();
    assert_eq!(snapshot.meta.name, "v1");
    assert_eq!(snapshot.phase, ServicePhase::Running);
    assert_eq!(v1_starts.load(Ordering::SeqCst), 2);
}
