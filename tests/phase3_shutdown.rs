use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, EventSink, ManagerConfig, RunningService, Service, ServiceContext,
    ServiceEvent, ServiceManager, ServiceMeta, ServiceSpec, ShutdownPolicy, StopMode,
};

struct NoopSink;

impl EventSink for NoopSink {
    fn emit(&self, _event: ServiceEvent) {}
}

fn meta(id: &str) -> ServiceMeta {
    ServiceMeta {
        id: id.into(),
        name: id.into(),
        kind: "slow".into(),
        description: None,
        tags: vec![],
    }
}

struct SlowRunning {
    force_called: Arc<AtomicBool>,
}

#[async_trait]
impl RunningService for SlowRunning {
    async fn stop(&mut self, mode: StopMode) -> Result<(), BackgroundError> {
        match mode {
            StopMode::Graceful => {
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok(())
            }
            StopMode::Force => {
                self.force_called.store(true, Ordering::SeqCst);
                Ok(())
            }
        }
    }
}

struct SlowService {
    meta: ServiceMeta,
    force_called: Arc<AtomicBool>,
}

#[async_trait]
impl Service for SlowService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        _ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        Ok(Box::new(SlowRunning {
            force_called: self.force_called.clone(),
        }))
    }
}

#[tokio::test]
async fn shutdown_escalates_to_force_when_graceful_stop_hangs() {
    let force_called = Arc::new(AtomicBool::new(false));
    let service = Arc::new(SlowService {
        meta: meta("slow"),
        force_called: force_called.clone(),
    });

    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    let mut spec = ServiceSpec::new(service);
    spec.shutdown = ShutdownPolicy {
        graceful_timeout: Duration::from_millis(50),
        force_timeout: Duration::from_millis(500),
    };
    manager.register(spec).await.unwrap();
    manager.start("slow").await.unwrap();

    tokio::time::timeout(Duration::from_secs(3), manager.shutdown())
        .await
        .expect("shutdown hung after force escalation");

    assert!(force_called.load(Ordering::SeqCst));
    assert!(manager.list().await.is_empty());
}
