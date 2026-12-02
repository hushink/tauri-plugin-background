use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, EventSink, HealthReport, HealthSpec, HealthStatus, ManagerConfig,
    RestartPolicy, RunningService, ServiceBuilder, ServiceContext, ServiceEvent, ServiceId,
    ServiceManager, ServiceMeta, ServicePhase, ServiceSpec, StopMode, health_probe_fn,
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

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn meta(id: &str) -> ServiceMeta {
    ServiceMeta::new(id, id, "test")
}

fn running_service() -> ServiceSpec {
    ServiceBuilder::new(meta("svc"))
        .start(|_ctx: ServiceContext| async move {
            Ok(Box::new(DummyRunning) as Box<dyn RunningService>)
        })
        .build()
        .unwrap()
}

#[tokio::test]
async fn startup_probe_is_independent_from_liveness() {
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    let startup_calls = Arc::new(AtomicU32::new(0));
    let liveness_calls = Arc::new(AtomicU32::new(0));

    let startup_calls_probe = startup_calls.clone();
    let startup = health_probe_fn("startup", move |_ctx| {
        let startup_calls_probe = startup_calls_probe.clone();
        async move {
            startup_calls_probe.fetch_add(1, Ordering::SeqCst);
            HealthReport::healthy(now_ms())
        }
    });
    let liveness_calls_probe = liveness_calls.clone();
    let liveness = health_probe_fn("liveness", move |_ctx| {
        let liveness_calls_probe = liveness_calls_probe.clone();
        async move {
            liveness_calls_probe.fetch_add(1, Ordering::SeqCst);
            HealthReport::unhealthy("liveness is down", now_ms())
        }
    });

    let mut health = HealthSpec::new(Arc::new(liveness)).with_startup_probe(Arc::new(startup));
    health.policy.failure_threshold = 1;
    health.policy.success_threshold = 1;
    health.timing.startup_timeout = Duration::from_millis(250);
    health.timing.startup_interval = Duration::from_millis(5);
    health.timing.interval = Duration::from_millis(10);
    health.timing.timeout = Duration::from_millis(100);

    let mut spec = running_service();
    spec.health = Some(health);
    spec.restart = RestartPolicy::Never;
    manager.register(spec).await.unwrap();

    manager
        .start("svc")
        .await
        .expect("a healthy startup probe must allow the start");
    assert_eq!(
        manager.status("svc").await.unwrap().phase,
        ServicePhase::Running
    );

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if manager.status("svc").await.unwrap().health == HealthStatus::Unhealthy {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the liveness probe should eventually mark the service unhealthy");

    assert!(startup_calls.load(Ordering::SeqCst) >= 1);
    assert!(liveness_calls.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn readiness_probe_gates_dependents_independently_from_liveness() {
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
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

    let mut dep = ServiceBuilder::new(meta("dep"))
        .start(|_ctx: ServiceContext| async move {
            Ok(Box::new(DummyRunning) as Box<dyn RunningService>)
        })
        .build()
        .unwrap();
    dep.health = Some(health);

    let api = ServiceBuilder::new(meta("api"))
        .dependencies(vec![ServiceId::new("dep")])
        .healthy_dependencies(vec![ServiceId::new("dep")])
        .start(|_ctx: ServiceContext| async move {
            Ok(Box::new(DummyRunning) as Box<dyn RunningService>)
        })
        .build()
        .unwrap();

    manager.register(dep).await.unwrap();
    manager.register(api).await.unwrap();
    manager.start("dep").await.unwrap();

    let api_manager = manager.clone();
    let api_start = tokio::spawn(async move { api_manager.start("api").await });

    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(
        manager.status("api").await.unwrap().phase,
        ServicePhase::Stopped,
        "a healthy liveness probe must not bypass readiness"
    );

    ready.store(true, Ordering::SeqCst);
    let api = tokio::time::timeout(Duration::from_secs(2), api_start)
        .await
        .expect("the dependent should start after readiness becomes healthy")
        .unwrap()
        .unwrap();
    assert_eq!(api.snapshot.phase, ServicePhase::Running);
}
