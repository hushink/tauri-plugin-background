use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, EventSink, HealthReport, HealthSpec, HealthStatus, HistoryBuffer, LogBuffer,
    ManagerConfig, RunningService, ServiceAuditKind, ServiceBuilder, ServiceContext, ServiceEvent,
    ServiceId, ServiceManager, ServiceMeta, ServicePhase, ServiceSpec, StopMode, health_probe_fn,
};

struct RecordingSink {
    events: Mutex<Vec<ServiceEvent>>,
    history: Arc<HistoryBuffer>,
}

impl RecordingSink {
    fn events(&self) -> Vec<ServiceEvent> {
        self.events.lock().unwrap().clone()
    }
}

impl EventSink for RecordingSink {
    fn emit(&self, event: ServiceEvent) {
        self.history.record_from_event(&event);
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

fn failing_health(fail: Arc<AtomicBool>) -> HealthSpec {
    let probe = health_probe_fn("flip", move |_ctx| {
        let fail = fail.clone();
        async move {
            if fail.load(Ordering::SeqCst) {
                HealthReport::unhealthy("down", now_ms())
            } else {
                HealthReport::healthy(now_ms())
            }
        }
    });
    let mut health = HealthSpec::new(Arc::new(probe));
    health.policy.failure_threshold = 1;
    health.policy.success_threshold = 1;
    health.timing.startup_timeout = Duration::from_secs(1);
    health.timing.startup_interval = Duration::from_millis(5);
    health.timing.interval = Duration::from_millis(10);
    health.timing.timeout = Duration::from_millis(100);
    health
}

fn spec(fail: Arc<AtomicBool>) -> ServiceSpec {
    let mut spec = ServiceBuilder::new(ServiceMeta::new("svc", "svc", "test"))
        .start(|_ctx: ServiceContext| async move {
            Ok(Box::new(DummyRunning) as Box<dyn RunningService>)
        })
        .build()
        .unwrap();
    spec.health = Some(failing_health(fail));
    spec
}

fn manager(sink: Arc<RecordingSink>, history: Arc<HistoryBuffer>) -> ServiceManager {
    ServiceManager::new_with_observability(
        sink,
        ManagerConfig::default(),
        Arc::new(LogBuffer::new(200)),
        history,
    )
}

fn status_states(events: &[ServiceEvent]) -> Vec<(ServicePhase, HealthStatus)> {
    events
        .iter()
        .filter_map(|event| match event {
            ServiceEvent::Status { snapshot } => Some((snapshot.phase, snapshot.health)),
            _ => None,
        })
        .collect()
}

fn count_status_audits(history: &HistoryBuffer) -> usize {
    history
        .get(&ServiceId::new("svc"), None)
        .iter()
        .filter(|entry| matches!(entry.kind, ServiceAuditKind::Status { .. }))
        .count()
}

fn count_health_audits(history: &HistoryBuffer) -> usize {
    history
        .get(&ServiceId::new("svc"), None)
        .iter()
        .filter(|entry| matches!(entry.kind, ServiceAuditKind::Health { .. }))
        .count()
}

#[tokio::test]
async fn healthy_ticks_do_not_republish_status_or_audit() {
    let history = Arc::new(HistoryBuffer::new(200));
    let sink = Arc::new(RecordingSink {
        events: Mutex::new(Vec::new()),
        history: history.clone(),
    });
    let manager = manager(sink.clone(), history.clone());
    manager
        .register(spec(Arc::new(AtomicBool::new(false))))
        .await
        .unwrap();
    manager.start("svc").await.unwrap();

    // Let several periodic health probes complete while the result stays
    // healthy. None of them may republish the full snapshot or an audit entry.
    tokio::time::sleep(Duration::from_millis(120)).await;

    let events = sink.events();
    assert_eq!(
        status_states(&events),
        vec![
            (ServicePhase::Starting, HealthStatus::Unknown),
            (ServicePhase::Running, HealthStatus::Healthy),
        ]
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, ServiceEvent::Health { .. }))
            .count(),
        0
    );
    assert_eq!(count_status_audits(&history), 2);
    assert_eq!(count_health_audits(&history), 0);
}

#[tokio::test]
async fn a_health_transition_emits_one_status_and_one_health_event() {
    let history = Arc::new(HistoryBuffer::new(200));
    let sink = Arc::new(RecordingSink {
        events: Mutex::new(Vec::new()),
        history: history.clone(),
    });
    let manager = manager(sink.clone(), history.clone());
    let fail = Arc::new(AtomicBool::new(false));
    manager.register(spec(fail.clone())).await.unwrap();
    manager.start("svc").await.unwrap();

    tokio::time::sleep(Duration::from_millis(40)).await;
    fail.store(true, Ordering::SeqCst);

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if manager.status("svc").await.unwrap().health == HealthStatus::Unhealthy {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("health did not become unhealthy");

    // More unhealthy ticks must not add events.
    tokio::time::sleep(Duration::from_millis(60)).await;

    let events = sink.events();
    assert_eq!(
        status_states(&events),
        vec![
            (ServicePhase::Starting, HealthStatus::Unknown),
            (ServicePhase::Running, HealthStatus::Healthy),
            (ServicePhase::Running, HealthStatus::Unhealthy),
        ]
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(
                event,
                ServiceEvent::Health {
                    health: HealthStatus::Unhealthy,
                    ..
                }
            ))
            .count(),
        1
    );
    assert_eq!(count_status_audits(&history), 3);
    assert_eq!(count_health_audits(&history), 1);
}
