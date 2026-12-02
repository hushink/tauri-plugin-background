use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, EventSink, ManagerConfig, RunningService, ServiceBuilder, ServiceContext,
    ServiceEvent, ServiceManager, ServiceMeta, ServicePhase, ServiceSpec, StopMode,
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

fn running_spec(id: &str) -> ServiceSpec {
    ServiceBuilder::new(ServiceMeta::new(id, id, "test"))
        .start(|_ctx: ServiceContext| async move {
            Ok(Box::new(DummyRunning) as Box<dyn RunningService>)
        })
        .build()
        .unwrap()
}

#[tokio::test]
async fn status_and_list_recompute_uptime_for_a_running_service() {
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    manager.register(running_spec("svc")).await.unwrap();
    manager.start("svc").await.unwrap();

    // A service without a health probe only publishes once when it starts.
    // Give it enough time that a fresh query must observe a non-trivial uptime.
    tokio::time::sleep(Duration::from_millis(150)).await;

    let status = manager.status("svc").await.unwrap();
    assert_eq!(status.phase, ServicePhase::Running);
    assert!(
        status.uptime_ms.unwrap_or(0) >= 100,
        "status uptime should be computed at query time, got {:?}",
        status.uptime_ms
    );

    let listed = manager.list().await;
    assert_eq!(listed.len(), 1);
    assert!(
        listed[0].uptime_ms.unwrap_or(0) >= 100,
        "list uptime should be computed at query time, got {:?}",
        listed[0].uptime_ms
    );
}
