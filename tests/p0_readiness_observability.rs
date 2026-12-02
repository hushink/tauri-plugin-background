use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, EventSink, HealthReport, HealthSpec, HealthStatus, ManagerConfig,
    RunningService, ServiceBuilder, ServiceContext, ServiceEvent, ServiceManager, ServiceMeta,
    StopMode, health_probe_fn,
};

struct RecordingSink {
    events: Mutex<Vec<ServiceEvent>>,
}

impl RecordingSink {
    fn events(&self) -> Vec<ServiceEvent> {
        self.events.lock().unwrap().clone()
    }
}

impl EventSink for RecordingSink {
    fn emit(&self, event: ServiceEvent) {
        self.events.lock().unwrap().push(event);
    }
}

struct DummyRunning;

#[async_trait]
impl RunningService for DummyRunning {
    async fn stop(&mut self, _mode: StopMode) -> Result<(), BackgroundError> {
        Ok(())
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[tokio::test]
async fn readiness_is_queryable_and_emitted_as_an_event() {
    let sink = Arc::new(RecordingSink {
        events: Mutex::new(Vec::new()),
    });
    let manager = ServiceManager::new(sink.clone(), ManagerConfig::default());
    let ready = Arc::new(AtomicBool::new(false));

    let liveness = health_probe_fn(
        "liveness",
        |_ctx| async move { HealthReport::healthy(now_ms()) },
    );
    let readiness_flag = ready.clone();
    let readiness = health_probe_fn("readiness", move |_ctx| {
        let readiness_flag = readiness_flag.clone();
        async move {
            if readiness_flag.load(Ordering::SeqCst) {
                HealthReport::healthy(now_ms())
            } else {
                HealthReport::unhealthy("warming up", now_ms())
            }
        }
    });

    let mut health = HealthSpec::new(Arc::new(liveness)).with_readiness_probe(Arc::new(readiness));
    health.policy.failure_threshold = 1;
    health.policy.success_threshold = 1;
    health.timing.startup_timeout = Duration::from_secs(1);
    health.timing.startup_interval = Duration::from_millis(5);
    health.timing.interval = Duration::from_millis(10);
    health.timing.timeout = Duration::from_millis(100);

    let mut spec = ServiceBuilder::new(ServiceMeta::new("svc", "svc", "test"))
        .start(|_ctx: ServiceContext| async move {
            Ok(Box::new(DummyRunning) as Box<dyn RunningService>)
        })
        .build()
        .unwrap();
    spec.health = Some(health);
    manager.register(spec).await.unwrap();
    manager.start("svc").await.unwrap();

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_ne!(
        manager.readiness("svc").await.unwrap(),
        HealthStatus::Healthy,
        "readiness should not be healthy before the probe passes"
    );

    ready.store(true, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if manager.readiness("svc").await.unwrap() == HealthStatus::Healthy {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("readiness did not become healthy");

    let events = sink.events();
    assert!(
        events.iter().any(|event| matches!(
            event,
            ServiceEvent::Readiness {
                readiness: HealthStatus::Healthy,
                ..
            }
        )),
        "a readiness transition must be observable as an event"
    );
}
