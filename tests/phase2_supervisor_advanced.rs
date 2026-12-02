use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, BackoffPolicy, ErrorCode, EventSink, ExitReason, HealthReport, HealthSpec,
    HealthStatus, ManagerConfig, RestartPolicy, RunningInfo, RunningService, Service,
    ServiceContext, ServiceEvent, ServiceExit, ServiceId, ServiceManager, ServiceMeta,
    ServicePhase, ServiceSpec, StartOutcome, StopMode, StopOutcome, health_probe_fn,
};

#[derive(Default)]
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

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Default)]
struct FakeControls {
    starts: AtomicU32,
    start_errors: Mutex<Vec<BackgroundError>>,
    stop_modes: Mutex<Vec<Arc<Mutex<Option<StopMode>>>>>,
    exits: Mutex<Vec<tokio::sync::oneshot::Sender<ServiceExit>>>,
}

struct FakeRunning {
    stop_mode: Arc<Mutex<Option<StopMode>>>,
    wait_rx: Option<tokio::sync::oneshot::Receiver<ServiceExit>>,
    info: RunningInfo,
}

#[async_trait]
impl RunningService for FakeRunning {
    async fn stop(&mut self, mode: StopMode) -> Result<(), BackgroundError> {
        *self.stop_mode.lock().unwrap() = Some(mode);
        Ok(())
    }

    async fn wait(&mut self) -> ServiceExit {
        match self.wait_rx.take() {
            Some(rx) => rx.await.unwrap_or_else(|_| ServiceExit {
                code: None,
                signal: None,
                reason: ExitReason::Manual,
                at: now_ms(),
            }),
            None => std::future::pending().await,
        }
    }

    fn info(&self) -> RunningInfo {
        self.info.clone()
    }
}

struct FakeService {
    meta: ServiceMeta,
    controls: Arc<FakeControls>,
}

#[async_trait]
impl Service for FakeService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        _ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        let attempt = self.controls.starts.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(error) = self.controls.start_errors.lock().unwrap().pop() {
            return Err(error);
        }

        let (exit_tx, exit_rx) = tokio::sync::oneshot::channel();
        self.controls.exits.lock().unwrap().push(exit_tx);

        let stop_mode = Arc::new(Mutex::new(None));
        self.controls
            .stop_modes
            .lock()
            .unwrap()
            .push(stop_mode.clone());

        Ok(Box::new(FakeRunning {
            stop_mode,
            wait_rx: Some(exit_rx),
            info: RunningInfo {
                pid: Some(1000 + attempt),
                started_at: Some(now_ms()),
                metrics: None,
                alive: true,
            },
        }))
    }
}

fn fake_spec(id: &str) -> (ServiceSpec, Arc<FakeControls>) {
    let meta = ServiceMeta {
        id: ServiceId::new(id),
        name: id.into(),
        kind: "fake".into(),
        description: None,
        tags: vec![],
    };
    let controls = Arc::new(FakeControls::default());
    let service = FakeService {
        meta,
        controls: controls.clone(),
    };
    (ServiceSpec::new(Arc::new(service)), controls)
}

fn fast_backoff() -> BackoffPolicy {
    BackoffPolicy {
        initial: Duration::from_millis(10),
        multiplier: 2.0,
        max: Duration::from_millis(50),
        jitter: 0.0,
    }
}

async fn wait_for_phase(
    manager: &ServiceManager,
    id: &str,
    phase: ServicePhase,
) -> tauri_plugin_background::ServiceSnapshot {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let snapshot = manager.status(id).await.unwrap();
            if snapshot.phase == phase {
                return snapshot;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("timed out waiting for phase")
}

#[tokio::test]
async fn abnormal_exit_restarts_after_backoff() {
    let sink = Arc::new(RecordingSink::default());
    let manager = ServiceManager::new(sink.clone(), ManagerConfig::default());
    let (mut spec, controls) = fake_spec("svc");
    spec.restart = RestartPolicy::OnFailure;
    spec.backoff = fast_backoff();
    spec.max_attempts = 2;
    spec.reset_after = Duration::from_secs(5);
    manager.register(spec).await.unwrap();

    let started = manager.start("svc").await.unwrap();
    assert_eq!(started.outcome, StartOutcome::Started);

    let exit_tx = controls.exits.lock().unwrap().remove(0);
    exit_tx
        .send(ServiceExit {
            code: Some(1),
            signal: None,
            reason: ExitReason::Exited,
            at: now_ms(),
        })
        .unwrap();

    wait_for_phase(&manager, "svc", ServicePhase::Restarting).await;
    wait_for_phase(&manager, "svc", ServicePhase::Running).await;
    assert_eq!(controls.starts.load(Ordering::SeqCst), 2);

    let events = sink.events();
    assert!(
        events
            .iter()
            .any(|event| matches!(event, ServiceEvent::Restart { attempt: 1, .. }))
    );
    assert!(events.iter().any(|event| matches!(
        event,
        ServiceEvent::Exit {
            will_restart: true,
            ..
        }
    )));
}

#[tokio::test]
async fn restart_budget_exhaustion_marks_failed() {
    let sink = Arc::new(RecordingSink::default());
    let manager = ServiceManager::new(sink.clone(), ManagerConfig::default());
    let (mut spec, controls) = fake_spec("svc");
    spec.restart = RestartPolicy::OnFailure;
    spec.backoff = fast_backoff();
    spec.max_attempts = 1;
    controls
        .start_errors
        .lock()
        .unwrap()
        .push(BackgroundError::new(ErrorCode::StartFailed, "first"));
    controls
        .start_errors
        .lock()
        .unwrap()
        .push(BackgroundError::new(ErrorCode::StartFailed, "second"));
    manager.register(spec).await.unwrap();

    let outcome = manager.start("svc").await.unwrap();
    assert_eq!(outcome.outcome, StartOutcome::Restarting);

    wait_for_phase(&manager, "svc", ServicePhase::Failed).await;
    assert_eq!(controls.starts.load(Ordering::SeqCst), 2);
    assert!(
        sink.events()
            .iter()
            .any(|event| matches!(event, ServiceEvent::Restart { attempt: 1, .. }))
    );
}

#[tokio::test]
async fn clean_exit_does_not_restart_on_failure_policy() {
    let sink = Arc::new(RecordingSink::default());
    let manager = ServiceManager::new(sink.clone(), ManagerConfig::default());
    let (mut spec, controls) = fake_spec("svc");
    spec.restart = RestartPolicy::OnFailure;
    spec.backoff = fast_backoff();
    manager.register(spec).await.unwrap();
    manager.start("svc").await.unwrap();

    let exit_tx = controls.exits.lock().unwrap().remove(0);
    exit_tx
        .send(ServiceExit {
            code: Some(0),
            signal: None,
            reason: ExitReason::Exited,
            at: now_ms(),
        })
        .unwrap();

    wait_for_phase(&manager, "svc", ServicePhase::Stopped).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(controls.starts.load(Ordering::SeqCst), 1);
    assert!(
        !sink
            .events()
            .iter()
            .any(|event| matches!(event, ServiceEvent::Restart { .. }))
    );
}

#[tokio::test]
async fn clean_exit_restarts_when_policy_is_always() {
    let sink = Arc::new(RecordingSink::default());
    let manager = ServiceManager::new(sink.clone(), ManagerConfig::default());
    let (mut spec, controls) = fake_spec("svc");
    spec.restart = RestartPolicy::Always;
    spec.backoff = fast_backoff();
    spec.max_attempts = 2;
    manager.register(spec).await.unwrap();
    manager.start("svc").await.unwrap();

    let exit_tx = controls.exits.lock().unwrap().remove(0);
    exit_tx
        .send(ServiceExit {
            code: Some(0),
            signal: None,
            reason: ExitReason::Exited,
            at: now_ms(),
        })
        .unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if controls.starts.load(Ordering::SeqCst) >= 2
                && manager.status("svc").await.unwrap().phase == ServicePhase::Running
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("service did not restart");
    assert_eq!(controls.starts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn stop_cancels_pending_restart_backoff() {
    let sink = Arc::new(RecordingSink::default());
    let manager = ServiceManager::new(sink.clone(), ManagerConfig::default());
    let (mut spec, controls) = fake_spec("svc");
    spec.restart = RestartPolicy::OnFailure;
    spec.backoff = BackoffPolicy {
        initial: Duration::from_secs(5),
        multiplier: 2.0,
        max: Duration::from_secs(5),
        jitter: 0.0,
    };
    spec.max_attempts = 2;
    manager.register(spec).await.unwrap();
    manager.start("svc").await.unwrap();

    let exit_tx = controls.exits.lock().unwrap().remove(0);
    exit_tx
        .send(ServiceExit {
            code: Some(1),
            signal: None,
            reason: ExitReason::Exited,
            at: now_ms(),
        })
        .unwrap();

    wait_for_phase(&manager, "svc", ServicePhase::Restarting).await;
    let stopped = manager.stop("svc").await.unwrap();
    assert_eq!(stopped.outcome, StopOutcome::Stopped);
    assert_eq!(stopped.snapshot.phase, ServicePhase::Stopped);

    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(controls.starts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn startup_health_timeout_fails_the_start() {
    let sink = Arc::new(RecordingSink::default());
    let manager = ServiceManager::new(sink, ManagerConfig::default());
    let (mut spec, controls) = fake_spec("svc");

    let probe = health_probe_fn("always-unhealthy", |_ctx| async {
        HealthReport::unhealthy("not ready", now_ms())
    });
    let mut health = HealthSpec::new(Arc::new(probe));
    health.timing.startup_timeout = Duration::from_millis(50);
    health.timing.startup_interval = Duration::from_millis(10);
    health.timing.timeout = Duration::from_millis(10);
    spec.health = Some(health);
    manager.register(spec).await.unwrap();

    let err = manager.start("svc").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::HealthTimeout);
    assert_eq!(controls.starts.load(Ordering::SeqCst), 1);

    let status = manager.status("svc").await.unwrap();
    assert_eq!(status.phase, ServicePhase::Failed);
    let stop_mode = *controls.stop_modes.lock().unwrap()[0].lock().unwrap();
    assert_eq!(stop_mode, Some(StopMode::Force));
}

#[tokio::test]
async fn liveness_probe_marks_service_unhealthy() {
    let sink = Arc::new(RecordingSink::default());
    let manager = ServiceManager::new(sink.clone(), ManagerConfig::default());
    let (mut spec, _controls) = fake_spec("svc");

    let calls = Arc::new(AtomicU32::new(0));
    let probe_calls = calls.clone();
    let probe = health_probe_fn("first-healthy-then-unhealthy", move |_ctx| {
        let call = probe_calls.fetch_add(1, Ordering::SeqCst);
        async move {
            if call == 0 {
                HealthReport::healthy(now_ms())
            } else {
                HealthReport::unhealthy("degraded", now_ms())
            }
        }
    });

    let mut health = HealthSpec::new(Arc::new(probe));
    health.policy.failure_threshold = 1;
    health.policy.success_threshold = 1;
    health.timing.startup_timeout = Duration::from_secs(1);
    health.timing.startup_interval = Duration::from_millis(10);
    health.timing.interval = Duration::from_millis(10);
    health.timing.timeout = Duration::from_millis(100);
    spec.health = Some(health);
    spec.restart = RestartPolicy::Never;
    manager.register(spec).await.unwrap();

    manager.start("svc").await.unwrap();
    let snapshot = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let snapshot = manager.status("svc").await.unwrap();
            if snapshot.health == HealthStatus::Unhealthy {
                return snapshot;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("health did not become unhealthy");

    assert_eq!(snapshot.phase, ServicePhase::Running);
    assert_eq!(snapshot.health, HealthStatus::Unhealthy);
    assert!(sink.events().iter().any(|event| matches!(
        event,
        ServiceEvent::Health {
            health: HealthStatus::Unhealthy,
            ..
        }
    )));
    assert!(calls.load(Ordering::SeqCst) >= 2);
}

#[tokio::test]
async fn unhealthy_service_restarts_when_policy_is_on_unhealthy() {
    let sink = Arc::new(RecordingSink::default());
    let manager = ServiceManager::new(sink.clone(), ManagerConfig::default());
    let (mut spec, controls) = fake_spec("svc");

    let calls = Arc::new(AtomicU32::new(0));
    let probe_calls = calls.clone();
    let probe = health_probe_fn("fail-second-call", move |_ctx| {
        let call = probe_calls.fetch_add(1, Ordering::SeqCst);
        async move {
            if call == 1 {
                HealthReport::unhealthy("degraded", now_ms())
            } else {
                HealthReport::healthy(now_ms())
            }
        }
    });

    let mut health = HealthSpec::new(Arc::new(probe));
    health.policy.failure_threshold = 1;
    health.policy.success_threshold = 1;
    health.timing.startup_timeout = Duration::from_secs(1);
    health.timing.startup_interval = Duration::from_millis(10);
    health.timing.interval = Duration::from_millis(10);
    health.timing.timeout = Duration::from_millis(100);
    spec.health = Some(health);
    spec.restart = RestartPolicy::OnUnhealthy;
    spec.backoff = fast_backoff();
    spec.max_attempts = 2;
    manager.register(spec).await.unwrap();

    manager.start("svc").await.unwrap();

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if controls.starts.load(Ordering::SeqCst) >= 2
                && manager.status("svc").await.unwrap().phase == ServicePhase::Running
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("service did not restart after becoming unhealthy");

    assert_eq!(controls.starts.load(Ordering::SeqCst), 2);
    assert!(sink.events().iter().any(|event| matches!(
        event,
        ServiceEvent::Health {
            health: HealthStatus::Unhealthy,
            ..
        }
    )));
    assert!(
        sink.events()
            .iter()
            .any(|event| matches!(event, ServiceEvent::Restart { attempt: 1, .. }))
    );
}

#[tokio::test]
async fn preflight_failure_never_restarts() {
    use tauri_plugin_background::preflight_fn;

    let sink = Arc::new(RecordingSink::default());
    let manager = ServiceManager::new(sink.clone(), ManagerConfig::default());
    let (mut spec, controls) = fake_spec("svc");
    spec.restart = RestartPolicy::Always;
    spec.backoff = fast_backoff();
    spec.preflight
        .push(Arc::new(preflight_fn("fails", |_ctx| async {
            Err(BackgroundError::new(
                ErrorCode::PrecheckFailed,
                "broken config",
            ))
        })));
    manager.register(spec).await.unwrap();

    let err = manager.start("svc").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::PrecheckFailed);
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(controls.starts.load(Ordering::SeqCst), 0);
    assert_eq!(
        manager.status("svc").await.unwrap().phase,
        ServicePhase::Failed
    );
}

#[tokio::test]
async fn auto_start_all_only_starts_flagged_services() {
    let sink = Arc::new(RecordingSink::default());
    let manager = ServiceManager::new(sink, ManagerConfig::default());
    let (auto, auto_controls) = fake_spec("auto");
    let (manual, manual_controls) = fake_spec("manual");
    manager.register(auto.with_auto_start(true)).await.unwrap();
    manager.register(manual).await.unwrap();

    let results = manager.auto_start_all().await;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0.as_str(), "auto");
    assert_eq!(auto_controls.starts.load(Ordering::SeqCst), 1);
    assert_eq!(manual_controls.starts.load(Ordering::SeqCst), 0);
    assert_eq!(
        manager.status("manual").await.unwrap().phase,
        ServicePhase::Stopped
    );
}
