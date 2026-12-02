use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, EventSink, ManagerConfig, RunningService, ServiceBuilder, ServiceContext,
    ServiceEvent, ServiceId, ServiceManager, ServiceMeta, ServicePhase, ServiceSpec, StopMode,
};
use tokio::sync::Notify;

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

struct DepControls {
    entered: Arc<Notify>,
    release: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

fn dep_spec(controls: Arc<DepControls>) -> ServiceSpec {
    ServiceBuilder::new(ServiceMeta::new("dep", "dep", "fake"))
        .start(move |_ctx: ServiceContext| {
            let controls = controls.clone();
            async move {
                let release = controls.release.lock().unwrap().take();
                controls.entered.notify_one();
                if let Some(release) = release {
                    let _ = release.await;
                }
                Ok(Box::new(DummyRunning) as Box<dyn RunningService>)
            }
        })
        .build()
        .unwrap()
}

fn api_spec() -> ServiceSpec {
    ServiceBuilder::new(ServiceMeta::new("api", "api", "fake"))
        .dependencies(vec![ServiceId::new("dep")])
        .start(|_ctx: ServiceContext| async move {
            Ok(Box::new(DummyRunning) as Box<dyn RunningService>)
        })
        .build()
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn dependency_readiness_reacts_to_watch_notifications_without_advancing_time() {
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    let entered = Arc::new(Notify::new());
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let controls = Arc::new(DepControls {
        entered: entered.clone(),
        release: Mutex::new(Some(release_rx)),
    });
    manager.register(dep_spec(controls)).await.unwrap();
    manager.register(api_spec()).await.unwrap();

    // A running blocking task inhibits Tokio's paused-clock auto-advance while
    // the readiness wait is in flight. A 20ms polling loop can therefore never
    // observe the dependency becoming ready; a watch notification still can.
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (block_release_tx, block_release_rx) = std::sync::mpsc::channel::<()>();
    let (watchdog_tx, watchdog_rx) = tokio::sync::oneshot::channel();
    let blocking = tokio::task::spawn_blocking(move || {
        let _ = started_tx.send(());
        if block_release_rx
            .recv_timeout(Duration::from_secs(2))
            .is_err()
        {
            let _ = watchdog_tx.send(());
        }
    });
    started_rx.recv().unwrap();

    let dep_manager = manager.clone();
    let dep_start = tokio::spawn(async move { dep_manager.start("dep").await });
    entered.notified().await;

    let api_manager = manager.clone();
    let api_start = tokio::spawn(async move { api_manager.start("api").await });

    // Let the API start reach the dependency wait and suspend there.
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }

    release_tx.send(()).unwrap();

    let snapshot = tokio::select! {
        result = async {
            dep_start.await.unwrap().unwrap();
            api_start.await.unwrap().unwrap();
            manager.status("api").await.unwrap()
        } => result,
        _ = watchdog_rx => {
            let _ = block_release_tx.send(());
            panic!(
                "dependency readiness did not react to the watch notification; it is still polling"
            );
        }
    };

    let _ = block_release_tx.send(());
    blocking.await.unwrap();
    assert_eq!(snapshot.phase, ServicePhase::Running);
}
