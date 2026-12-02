use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, EventSink, FileStateStore, ManagerConfig, RunningService, ServiceBuilder,
    ServiceContext, ServiceEvent, ServiceManager, ServiceMeta, ServicePhase, ServiceSpec,
    StatePersistence, StopMode,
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

fn fake_spec(id: &str, name: &str, auto_start: bool) -> (ServiceSpec, Arc<AtomicU32>) {
    let starts = Arc::new(AtomicU32::new(0));
    let counter = starts.clone();
    let spec = ServiceBuilder::new(ServiceMeta::new(id, name, "fake"))
        .auto_start(auto_start)
        .start(move |_ctx: ServiceContext| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(Box::new(DummyRunning) as Box<dyn RunningService>)
            }
        })
        .build()
        .unwrap();
    (spec, starts)
}

fn temp_path(name: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "tauri-plugin-background-p0-desired-{}-{name}-{nonce}.json",
        std::process::id()
    ))
}

fn manager_with_state(path: &PathBuf) -> ServiceManager {
    let store: Arc<dyn StatePersistence> = Arc::new(FileStateStore::new(path));
    ServiceManager::new_with_state(Arc::new(NoopSink), ManagerConfig::default(), Some(store))
        .unwrap()
}

#[tokio::test]
async fn enable_restores_auto_start_behavior_across_restarts() {
    let path = temp_path("enable");
    let first = manager_with_state(&path);
    let (spec, _) = fake_spec("svc", "svc", true);
    first.register(spec).await.unwrap();
    first.start("svc").await.unwrap();
    first.disable("svc").await.unwrap();
    first.enable("svc").await.unwrap();
    first.shutdown().await;

    let reopened = manager_with_state(&path);
    let (spec, starts) = fake_spec("svc", "svc", true);
    reopened.register(spec).await.unwrap();

    let results = reopened.auto_start_all().await;
    assert_eq!(
        results.len(),
        1,
        "an enabled service must fall back to its autoStart flag"
    );
    assert!(results[0].1.is_ok());
    assert_eq!(starts.load(Ordering::SeqCst), 1);
    assert_eq!(
        reopened.status("svc").await.unwrap().phase,
        ServicePhase::Running
    );

    let _ = std::fs::remove_file(path);
}

#[tokio::test]
async fn config_apply_does_not_resurrect_an_explicitly_stopped_service() {
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    let (v1, _) = fake_spec("svc", "v1", true);
    manager.apply_changes(vec![v1], vec![]).await.unwrap();
    assert_eq!(
        manager.status("svc").await.unwrap().phase,
        ServicePhase::Running
    );

    manager.stop("svc").await.unwrap();
    assert_eq!(
        manager.status("svc").await.unwrap().phase,
        ServicePhase::Stopped
    );

    let (v2, v2_starts) = fake_spec("svc", "v2", true);
    manager.apply_changes(vec![v2], vec![]).await.unwrap();

    assert_eq!(
        manager.status("svc").await.unwrap().phase,
        ServicePhase::Stopped,
        "an explicit stop must win over the autoStart flag during config apply"
    );
    assert_eq!(v2_starts.load(Ordering::SeqCst), 0);
}
