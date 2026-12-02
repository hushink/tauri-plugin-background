use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, DesiredState, EventSink, HistoryBuffer, LogBuffer, ManagerConfig,
    RunningService, ServiceBuilder, ServiceContext, ServiceEvent, ServiceId, ServiceManager,
    ServiceMeta, ServiceSpec, StatePersistence, StopMode,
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

#[derive(Default)]
struct CountingPersistence {
    desired_saves: AtomicUsize,
    disabled: Mutex<HashSet<ServiceId>>,
    desired: Mutex<HashMap<ServiceId, DesiredState>>,
}

impl StatePersistence for CountingPersistence {
    fn load(&self) -> Result<HashSet<ServiceId>, BackgroundError> {
        Ok(self.disabled.lock().unwrap().clone())
    }

    fn save(&self, disabled: &HashSet<ServiceId>) -> Result<(), BackgroundError> {
        *self.disabled.lock().unwrap() = disabled.clone();
        Ok(())
    }

    fn load_desired(&self) -> Result<HashMap<ServiceId, DesiredState>, BackgroundError> {
        Ok(self.desired.lock().unwrap().clone())
    }

    fn save_desired(
        &self,
        desired: &HashMap<ServiceId, DesiredState>,
    ) -> Result<(), BackgroundError> {
        self.desired_saves.fetch_add(1, Ordering::SeqCst);
        *self.desired.lock().unwrap() = desired.clone();
        Ok(())
    }
}

fn spec(id: &str) -> ServiceSpec {
    ServiceBuilder::new(ServiceMeta::new(id, id, "fake"))
        .auto_start(true)
        .start(|_ctx: ServiceContext| async move {
            Ok(Box::new(DummyRunning) as Box<dyn RunningService>)
        })
        .build()
        .unwrap()
}

#[tokio::test]
async fn auto_start_and_stop_all_persist_desired_state_once_per_batch() {
    let store = Arc::new(CountingPersistence::default());
    let persistence: Arc<dyn StatePersistence> = store.clone();
    let manager = ServiceManager::new_with_observability_and_state(
        Arc::new(NoopSink),
        ManagerConfig::default(),
        Arc::new(LogBuffer::new(10)),
        Arc::new(HistoryBuffer::new(10)),
        Some(persistence),
    )
    .unwrap();

    for index in 0..20 {
        manager
            .register(spec(&format!("svc-{index:02}")))
            .await
            .unwrap();
    }
    assert_eq!(store.desired_saves.load(Ordering::SeqCst), 0);

    let started = manager.auto_start_all().await;
    assert_eq!(started.len(), 20);
    assert!(started.iter().all(|(_, result)| result.is_ok()));
    assert_eq!(
        store.desired_saves.load(Ordering::SeqCst),
        1,
        "starting a batch must persist the desired map once, not once per service"
    );
    {
        let desired = store.desired.lock().unwrap();
        assert_eq!(desired.len(), 20);
        assert!(
            desired
                .values()
                .all(|state| *state == DesiredState::Running)
        );
    }

    store.desired_saves.store(0, Ordering::SeqCst);
    let stopped = manager.stop_all().await;
    assert_eq!(stopped.len(), 20);
    assert!(stopped.iter().all(|result| result.error.is_none()));
    assert_eq!(
        store.desired_saves.load(Ordering::SeqCst),
        1,
        "stopping a batch must persist the desired map once, not once per service"
    );
    {
        let desired = store.desired.lock().unwrap();
        assert_eq!(desired.len(), 20);
        assert!(
            desired
                .values()
                .all(|state| *state == DesiredState::Stopped)
        );
    }
}
