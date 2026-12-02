use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, ErrorCode, EventSink, ExitReason, ManagerConfig, RunningInfo, RunningService,
    Service, ServiceContext, ServiceEvent, ServiceExit, ServiceFactory, ServiceId, ServiceManager,
    ServiceMeta, ServicePhase, ServiceSpec, StartOutcome, StopMode, StopOutcome, preflight_fn,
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

fn manager(sink: Arc<RecordingSink>) -> ServiceManager {
    ServiceManager::new(sink, ManagerConfig::default())
}

#[tokio::test]
async fn start_and_stop_a_fake_service() {
    let sink = Arc::new(RecordingSink::default());
    let manager = manager(sink.clone());
    let (spec, controls) = fake_spec("svc");
    manager.register(spec).await.unwrap();

    let started = manager.start("svc").await.unwrap();
    assert_eq!(started.outcome, StartOutcome::Started);
    assert_eq!(started.snapshot.phase, ServicePhase::Running);
    assert_eq!(started.snapshot.pid, Some(1001));
    assert_eq!(controls.starts.load(Ordering::SeqCst), 1);

    let status = manager.status("svc").await.unwrap();
    assert_eq!(status.phase, ServicePhase::Running);

    let stopped = manager.stop("svc").await.unwrap();
    assert_eq!(stopped.outcome, StopOutcome::Stopped);
    assert_eq!(stopped.snapshot.phase, ServicePhase::Stopped);
    assert_eq!(
        stopped.snapshot.exit.as_ref().map(|exit| exit.reason),
        Some(ExitReason::Manual)
    );

    let stop_mode = *controls.stop_modes.lock().unwrap()[0].lock().unwrap();
    assert_eq!(stop_mode, Some(StopMode::Graceful));

    let events = sink.events();
    assert!(events.iter().any(|event| matches!(
        event,
        ServiceEvent::Status { snapshot } if snapshot.phase == ServicePhase::Running
    )));
    assert!(events.iter().any(|event| matches!(
        event,
        ServiceEvent::Status { snapshot } if snapshot.phase == ServicePhase::Stopped
    )));
}

#[tokio::test]
async fn start_and_stop_are_idempotent() {
    let sink = Arc::new(RecordingSink::default());
    let manager = manager(sink);
    let (spec, controls) = fake_spec("svc");
    manager.register(spec).await.unwrap();

    let first = manager.start("svc").await.unwrap();
    assert_eq!(first.outcome, StartOutcome::Started);
    let second = manager.start("svc").await.unwrap();
    assert_eq!(second.outcome, StartOutcome::AlreadyRunning);
    assert_eq!(controls.starts.load(Ordering::SeqCst), 1);

    let first_stop = manager.stop("svc").await.unwrap();
    assert_eq!(first_stop.outcome, StopOutcome::Stopped);
    let second_stop = manager.stop("svc").await.unwrap();
    assert_eq!(second_stop.outcome, StopOutcome::AlreadyStopped);
}

#[tokio::test]
async fn unknown_ids_return_not_found() {
    let sink = Arc::new(RecordingSink::default());
    let manager = manager(sink);

    let err = manager.start("missing").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound);
    let err = manager.stop("missing").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound);
    let err = manager.status("missing").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound);
}

#[tokio::test]
async fn duplicate_registration_is_rejected() {
    let sink = Arc::new(RecordingSink::default());
    let manager = manager(sink);

    let (first, _) = fake_spec("dup");
    let (second, _) = fake_spec("dup");
    manager.register(first).await.unwrap();
    let err = manager.register(second).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::DuplicateId);
}

#[tokio::test]
async fn list_returns_sorted_snapshots() {
    let sink = Arc::new(RecordingSink::default());
    let manager = manager(sink);
    let (b, _) = fake_spec("b");
    let (a, _) = fake_spec("a");
    manager.register(b).await.unwrap();
    manager.register(a).await.unwrap();

    let list = manager.list().await;
    assert_eq!(list.len(), 2);
    assert_eq!(list[0].meta.id.as_str(), "a");
    assert_eq!(list[1].meta.id.as_str(), "b");
    assert!(
        list.iter()
            .all(|snapshot| snapshot.phase == ServicePhase::Stopped)
    );
}

#[tokio::test]
async fn preflight_failure_prevents_start() {
    let sink = Arc::new(RecordingSink::default());
    let manager = manager(sink);
    let (mut spec, controls) = fake_spec("pf");
    spec.preflight
        .push(Arc::new(preflight_fn("fails", |_ctx| async {
            Err(BackgroundError::new(ErrorCode::PrecheckFailed, "no good"))
        })));
    manager.register(spec).await.unwrap();

    let err = manager.start("pf").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::PrecheckFailed);
    assert_eq!(controls.starts.load(Ordering::SeqCst), 0);

    let status = manager.status("pf").await.unwrap();
    assert_eq!(status.phase, ServicePhase::Failed);
}

#[tokio::test]
async fn backend_start_failure_is_reported() {
    let sink = Arc::new(RecordingSink::default());
    let manager = manager(sink);
    let (spec, controls) = fake_spec("fail");
    controls
        .start_errors
        .lock()
        .unwrap()
        .push(BackgroundError::new(ErrorCode::StartFailed, "boom"));
    manager.register(spec).await.unwrap();

    let err = manager.start("fail").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::StartFailed);

    let status = manager.status("fail").await.unwrap();
    assert_eq!(status.phase, ServicePhase::Failed);
}

#[tokio::test]
async fn kill_forces_stop() {
    let sink = Arc::new(RecordingSink::default());
    let manager = manager(sink);
    let (spec, controls) = fake_spec("svc");
    manager.register(spec).await.unwrap();
    manager.start("svc").await.unwrap();

    let killed = manager.kill("svc").await.unwrap();
    assert_eq!(killed.outcome, StopOutcome::Stopped);
    let stop_mode = *controls.stop_modes.lock().unwrap()[0].lock().unwrap();
    assert_eq!(stop_mode, Some(StopMode::Force));
    assert_eq!(
        killed.snapshot.exit.as_ref().map(|exit| exit.reason),
        Some(ExitReason::Killed)
    );
}

#[tokio::test]
async fn restart_stops_then_starts() {
    let sink = Arc::new(RecordingSink::default());
    let manager = manager(sink);
    let (spec, controls) = fake_spec("svc");
    manager.register(spec).await.unwrap();
    manager.start("svc").await.unwrap();

    let restarted = manager.restart("svc").await.unwrap();
    assert_eq!(restarted.outcome, StartOutcome::Started);
    assert_eq!(restarted.snapshot.phase, ServicePhase::Running);
    assert_eq!(controls.starts.load(Ordering::SeqCst), 2);
    let stop_mode = *controls.stop_modes.lock().unwrap()[0].lock().unwrap();
    assert_eq!(stop_mode, Some(StopMode::Graceful));
}

#[tokio::test]
async fn stop_all_stops_every_service() {
    let sink = Arc::new(RecordingSink::default());
    let manager = manager(sink);
    let (one, _) = fake_spec("one");
    let (two, _) = fake_spec("two");
    manager.register(one).await.unwrap();
    manager.register(two).await.unwrap();
    manager.start("one").await.unwrap();
    manager.start("two").await.unwrap();

    let results = manager.stop_all().await;
    assert_eq!(results.len(), 2);
    for id in ["one", "two"] {
        let status = manager.status(id).await.unwrap();
        assert_eq!(status.phase, ServicePhase::Stopped);
    }
}

struct FakeFactory {
    kind: &'static str,
    dynamic: bool,
}

impl ServiceFactory for FakeFactory {
    fn kind(&self) -> &'static str {
        self.kind
    }

    fn allows_dynamic_create(&self) -> bool {
        self.dynamic
    }

    fn create(
        &self,
        id: ServiceId,
        _config: serde_json::Value,
    ) -> Result<ServiceSpec, BackgroundError> {
        let meta = ServiceMeta {
            id: id.clone(),
            name: id.to_string(),
            kind: self.kind.into(),
            description: None,
            tags: vec![],
        };
        let controls = Arc::new(FakeControls::default());
        let service = FakeService { meta, controls };
        Ok(ServiceSpec::new(Arc::new(service)))
    }
}

#[tokio::test]
async fn dynamic_create_is_opt_in_and_remove_is_dynamic_only() {
    let sink = Arc::new(RecordingSink::default());
    let manager = manager(sink);
    manager
        .register_factory(Arc::new(FakeFactory {
            kind: "static-kind",
            dynamic: false,
        }))
        .await
        .unwrap();
    manager
        .register_factory(Arc::new(FakeFactory {
            kind: "dynamic-kind",
            dynamic: true,
        }))
        .await
        .unwrap();

    let err = manager
        .create(
            ServiceId::new("dyn-denied"),
            "static-kind",
            serde_json::json!({}),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::DynamicCreateNotAllowed);

    let created = manager
        .create(ServiceId::new("dyn"), "dynamic-kind", serde_json::json!({}))
        .await
        .unwrap();
    assert_eq!(created.meta.id.as_str(), "dyn");
    assert_eq!(created.phase, ServicePhase::Stopped);

    let (static_spec, _) = fake_spec("static");
    manager.register(static_spec).await.unwrap();
    let err = manager.remove("static").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::NotRemovable);

    manager.start("dyn").await.unwrap();
    manager.remove("dyn").await.unwrap();
    let err = manager.status("dyn").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound);
}
