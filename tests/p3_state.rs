use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundConfig, BackgroundError, ErrorCode, EventSink, FileStateStore, ManagerConfig,
    RunningService, ServiceBuilder, ServiceContext, ServiceEvent, ServiceId, ServiceManager,
    ServiceMeta, ServicePhase, ServiceSpec, StatePersistence, StopMode,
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

fn fake_spec(id: &str, auto_start: bool) -> (ServiceSpec, Arc<AtomicU32>) {
    let meta = ServiceMeta {
        id: ServiceId::new(id),
        name: id.into(),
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
        "tauri-plugin-background-state-{}-{name}-{nonce}.json",
        std::process::id()
    ))
}

fn manager_with_state(path: &PathBuf) -> ServiceManager {
    let store: Arc<dyn StatePersistence> = Arc::new(FileStateStore::new(path));
    ServiceManager::new_with_state(Arc::new(NoopSink), ManagerConfig::default(), Some(store))
        .unwrap()
}

#[test]
fn file_state_store_round_trips_disabled_ids() {
    let path = temp_path("store");
    let store = FileStateStore::new(path.clone());
    let mut disabled = HashSet::new();
    disabled.insert(ServiceId::new("alpha"));
    disabled.insert(ServiceId::new("beta"));

    store.save(&disabled).unwrap();
    let loaded = store.load().unwrap();
    assert_eq!(loaded, disabled);

    let content = std::fs::read_to_string(&path).unwrap();
    assert!(content.contains("alpha"));
    assert!(!path.with_extension("tmp").exists());
    let _ = std::fs::remove_file(path);
}

#[test]
fn file_state_store_missing_file_is_empty() {
    let store = FileStateStore::new(temp_path("missing"));
    assert!(store.load().unwrap().is_empty());
}

#[tokio::test]
async fn disable_stops_blocks_start_and_persists() {
    let path = temp_path("disable");
    let manager = manager_with_state(&path);
    let (spec, starts) = fake_spec("svc", true);
    manager.register(spec).await.unwrap();
    manager.start("svc").await.unwrap();
    assert_eq!(starts.load(Ordering::SeqCst), 1);

    let state = manager.disable("svc").await.unwrap();
    assert!(!state.enabled);
    assert_eq!(
        manager.status("svc").await.unwrap().phase,
        ServicePhase::Stopped
    );

    let err = manager.start("svc").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Disabled);
    assert_eq!(starts.load(Ordering::SeqCst), 1);

    let auto = manager.auto_start_all().await;
    assert!(auto.is_empty());
    assert_eq!(starts.load(Ordering::SeqCst), 1);

    let reopened = manager_with_state(&path);
    reopened.register(fake_spec("svc", true).0).await.unwrap();
    let persisted = reopened.state("svc").await.unwrap();
    assert!(!persisted.enabled);
    assert_eq!(
        reopened.start("svc").await.unwrap_err().code,
        ErrorCode::Disabled
    );

    let enabled = reopened.enable("svc").await.unwrap();
    assert!(enabled.enabled);
    reopened.start("svc").await.unwrap();
    assert_eq!(
        reopened.status("svc").await.unwrap().phase,
        ServicePhase::Running
    );

    let _ = std::fs::remove_file(path);
}

#[tokio::test]
async fn state_queries_are_sorted_and_unknown_ids_fail() {
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    manager.register(fake_spec("b", false).0).await.unwrap();
    manager.register(fake_spec("a", true).0).await.unwrap();

    let states = manager.states().await;
    assert_eq!(
        states
            .iter()
            .map(|state| state.id.as_str())
            .collect::<Vec<_>>(),
        vec!["a", "b"]
    );
    assert!(states[0].enabled);
    assert!(states[0].auto_start);
    assert!(!states[1].auto_start);

    assert_eq!(
        manager.state("missing").await.unwrap_err().code,
        ErrorCode::NotFound
    );
    assert_eq!(
        manager.disable("missing").await.unwrap_err().code,
        ErrorCode::NotFound
    );
    assert_eq!(
        manager.enable("missing").await.unwrap_err().code,
        ErrorCode::NotFound
    );
}

#[tokio::test]
async fn disabled_services_are_cleared_when_removed() {
    let path = temp_path("remove");
    let store: Arc<dyn StatePersistence> = Arc::new(FileStateStore::new(path.clone()));
    let manager =
        ServiceManager::new_with_state(Arc::new(NoopSink), ManagerConfig::default(), Some(store))
            .unwrap();

    struct DynamicFactory {
        starts: Arc<AtomicU32>,
    }
    impl tauri_plugin_background::ServiceFactory for DynamicFactory {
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
            let starts = self.starts.clone();
            let meta = ServiceMeta {
                id,
                name: "dynamic".into(),
                kind: "dynamic".into(),
                description: None,
                tags: vec![],
            };
            Ok(ServiceBuilder::new(meta)
                .start(move |_ctx: ServiceContext| {
                    let starts = starts.clone();
                    async move {
                        starts.fetch_add(1, Ordering::SeqCst);
                        Ok(Box::new(DummyRunning) as Box<dyn RunningService>)
                    }
                })
                .build()
                .unwrap())
        }
    }

    manager
        .register_factory(Arc::new(DynamicFactory {
            starts: Arc::new(AtomicU32::new(0)),
        }))
        .await
        .unwrap();
    manager
        .create(ServiceId::new("dyn"), "dynamic", serde_json::json!({}))
        .await
        .unwrap();
    manager.disable("dyn").await.unwrap();
    manager.remove("dyn").await.unwrap();

    let reopened = manager_with_state(&path);
    reopened.register(fake_spec("dyn", false).0).await.unwrap();
    assert!(reopened.state("dyn").await.unwrap().enabled);
    let _ = std::fs::remove_file(path);
}

#[test]
fn default_permissions_include_read_only_state_queries() {
    let default = include_str!("../permissions/default.toml");
    assert!(default.contains("allow-state"));
    assert!(default.contains("allow-states"));
    assert!(!default.contains("allow-enable"));
    assert!(!default.contains("allow-disable"));
}

#[test]
fn config_parses_state_file() {
    let config: BackgroundConfig = serde_json::from_value(serde_json::json!({
        "stateFile": "background-state.json"
    }))
    .unwrap();
    assert_eq!(config.state_file.as_deref(), Some("background-state.json"));
}
