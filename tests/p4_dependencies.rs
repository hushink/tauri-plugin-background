use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundConfig, BackgroundError, BackoffPolicy, ErrorCode, EventSink, ExitReason,
    HealthReport, HealthSpec, HealthStatus, ManagerConfig, RestartPolicy, RunningInfo,
    RunningService, Service, ServiceBuilder, ServiceConfig, ServiceContext, ServiceEvent,
    ServiceExit, ServiceFactory, ServiceId, ServiceManager, ServiceMeta, ServicePhase, ServiceSpec,
    StopMode, health_probe_fn,
};

struct NoopSink;

impl EventSink for NoopSink {
    fn emit(&self, _event: ServiceEvent) {}
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Default)]
struct Controls {
    starts: AtomicU32,
    exits: Mutex<Vec<tokio::sync::oneshot::Sender<ServiceExit>>>,
}

struct FakeRunning {
    exit: Option<tokio::sync::oneshot::Receiver<ServiceExit>>,
}

#[async_trait]
impl RunningService for FakeRunning {
    async fn stop(&mut self, _mode: StopMode) -> Result<(), BackgroundError> {
        Ok(())
    }

    async fn wait(&mut self) -> ServiceExit {
        match self.exit.take() {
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
        RunningInfo::default()
    }
}

struct FakeService {
    meta: ServiceMeta,
    controls: Arc<Controls>,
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
        self.controls.starts.fetch_add(1, Ordering::SeqCst);
        let (exit_tx, exit_rx) = tokio::sync::oneshot::channel();
        self.controls.exits.lock().unwrap().push(exit_tx);
        Ok(Box::new(FakeRunning {
            exit: Some(exit_rx),
        }))
    }
}

fn fake_spec(id: &str, depends_on: &[&str]) -> (ServiceSpec, Arc<Controls>) {
    let meta = ServiceMeta {
        id: ServiceId::new(id),
        name: id.into(),
        kind: "fake".into(),
        description: None,
        tags: vec![],
    };
    let controls = Arc::new(Controls::default());
    let service = FakeService {
        meta,
        controls: controls.clone(),
    };
    let spec = ServiceSpec::new(Arc::new(service)).with_dependencies(
        depends_on
            .iter()
            .map(|id| ServiceId::new(*id))
            .collect::<Vec<_>>(),
    );
    (spec, controls)
}

fn manager() -> ServiceManager {
    ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default())
}

fn fast_backoff() -> BackoffPolicy {
    BackoffPolicy {
        initial: Duration::from_millis(10),
        multiplier: 1.0,
        max: Duration::from_millis(20),
        jitter: 0.0,
    }
}

fn toggle_health(healthy: Arc<AtomicBool>) -> HealthSpec {
    let probe = health_probe_fn("toggle", move |_ctx| {
        let healthy = healthy.clone();
        async move {
            if healthy.load(Ordering::SeqCst) {
                HealthReport::healthy(now_ms())
            } else {
                HealthReport::unhealthy("dependency is down", now_ms())
            }
        }
    });
    let mut spec = HealthSpec::new(Arc::new(probe));
    spec.policy.failure_threshold = 1;
    spec.timing.startup_timeout = Duration::from_secs(2);
    spec.timing.startup_interval = Duration::from_millis(10);
    spec.timing.interval = Duration::from_millis(10);
    spec.timing.timeout = Duration::from_millis(100);
    spec
}

fn trigger_exit(controls: &Controls, reason: ExitReason) {
    let sender = controls.exits.lock().unwrap().remove(0);
    sender
        .send(ServiceExit {
            code: Some(1),
            signal: None,
            reason,
            at: now_ms(),
        })
        .unwrap();
}

async fn wait_for_health(
    manager: &ServiceManager,
    id: &str,
    health: HealthStatus,
) -> tauri_plugin_background::ServiceSnapshot {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let snapshot = manager.status(id).await.unwrap();
            if snapshot.health == health {
                return snapshot;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("timed out waiting for health")
}

#[test]
fn config_parses_health_requirements_and_restart_propagation() {
    let config: BackgroundConfig = serde_json::from_value(serde_json::json!({
        "services": [
            { "id": "db", "kind": "test" },
            {
                "id": "api",
                "kind": "test",
                "dependsOn": ["db"],
                "healthyDependencies": ["db"],
                "restartDependents": false
            }
        ]
    }))
    .unwrap();

    assert_eq!(
        config.services[1]
            .healthy_dependencies
            .iter()
            .map(ServiceId::as_str)
            .collect::<Vec<_>>(),
        vec!["db"]
    );
    assert_eq!(config.services[1].restart_dependents, Some(false));
    config.validate().unwrap();
}

#[test]
fn config_rejects_unknown_healthy_dependencies() {
    let config: BackgroundConfig = serde_json::from_value(serde_json::json!({
        "services": [
            { "id": "api", "kind": "test", "dependsOn": ["db"], "healthyDependencies": ["db"] }
        ]
    }))
    .unwrap();

    let error = config.validate().unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidConfig);
    assert_eq!(
        error.service_id.as_ref().map(ServiceId::as_str),
        Some("api")
    );
}

#[test]
fn config_rejects_health_requirements_that_are_not_dependencies() {
    struct Factory;

    impl ServiceFactory for Factory {
        fn kind(&self) -> &'static str {
            "test"
        }

        fn create(
            &self,
            id: ServiceId,
            _config: serde_json::Value,
        ) -> Result<ServiceSpec, BackgroundError> {
            let meta = ServiceMeta {
                id,
                name: "test".into(),
                kind: "test".into(),
                description: None,
                tags: vec![],
            };
            Ok(ServiceSpec::new(Arc::new(FakeService {
                meta,
                controls: Arc::new(Controls::default()),
            })))
        }
    }

    let config: ServiceConfig = serde_json::from_value(serde_json::json!({
        "id": "api",
        "kind": "test",
        "dependsOn": ["db"],
        "healthyDependencies": ["cache"]
    }))
    .unwrap();

    let error = config.build_spec(&Factory, None).unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidConfig);
    assert_eq!(
        error.service_id.as_ref().map(ServiceId::as_str),
        Some("api")
    );
}

#[test]
fn config_builds_health_requirements_and_propagation_options() {
    struct Factory;

    impl ServiceFactory for Factory {
        fn kind(&self) -> &'static str {
            "test"
        }

        fn create(
            &self,
            id: ServiceId,
            _config: serde_json::Value,
        ) -> Result<ServiceSpec, BackgroundError> {
            let meta = ServiceMeta {
                id,
                name: "test".into(),
                kind: "test".into(),
                description: None,
                tags: vec![],
            };
            Ok(ServiceSpec::new(Arc::new(FakeService {
                meta,
                controls: Arc::new(Controls::default()),
            })))
        }
    }

    let config: ServiceConfig = serde_json::from_value(serde_json::json!({
        "id": "api",
        "kind": "test",
        "dependsOn": ["db"],
        "healthyDependencies": ["db"],
        "restartDependents": false
    }))
    .unwrap();

    let spec = config.build_spec(&Factory, None).unwrap();
    assert_eq!(
        spec.healthy_dependencies
            .iter()
            .map(ServiceId::as_str)
            .collect::<Vec<_>>(),
        vec!["db"]
    );
    assert!(!spec.restart_dependents);
}

#[test]
fn spec_defaults_keep_health_gating_opt_in_and_propagation_on() {
    let (spec, _) = fake_spec("svc", &[]);
    assert!(spec.healthy_dependencies.is_empty());
    assert!(spec.restart_dependents);

    let meta = spec.service.meta().clone();
    let built = ServiceBuilder::new(meta)
        .start(|_ctx| async { Ok(Box::new(FakeRunning { exit: None }) as Box<dyn RunningService>) })
        .dependencies(vec![ServiceId::new("db")])
        .healthy_dependencies(vec![ServiceId::new("db")])
        .restart_dependents(false)
        .build()
        .unwrap();
    assert_eq!(
        built
            .healthy_dependencies
            .iter()
            .map(ServiceId::as_str)
            .collect::<Vec<_>>(),
        vec!["db"]
    );
    assert!(!built.restart_dependents);
}

#[tokio::test]
async fn dependent_start_waits_for_dependency_health_when_required() {
    let manager = manager();
    let healthy = Arc::new(AtomicBool::new(true));
    let (mut db, _db_controls) = fake_spec("db", &[]);
    db.health = Some(toggle_health(healthy.clone()));
    let (mut api, api_controls) = fake_spec("api", &["db"]);
    api.healthy_dependencies = vec![ServiceId::new("db")];
    manager.register(db).await.unwrap();
    manager.register(api).await.unwrap();

    manager.start("db").await.unwrap();
    healthy.store(false, Ordering::SeqCst);
    wait_for_health(&manager, "db", HealthStatus::Unhealthy).await;

    let background = manager.clone();
    let start = tokio::spawn(async move { background.start("api").await });
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(!start.is_finished());
    assert_eq!(api_controls.starts.load(Ordering::SeqCst), 0);

    healthy.store(true, Ordering::SeqCst);
    let started = tokio::time::timeout(Duration::from_secs(2), start)
        .await
        .expect("dependent did not start after the dependency recovered")
        .unwrap()
        .unwrap();
    assert_eq!(started.snapshot.phase, ServicePhase::Running);
    assert_eq!(api_controls.starts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn registration_rejects_health_requirements_outside_dependencies() {
    let manager = manager();
    let (db, _db_controls) = fake_spec("db", &[]);
    let (mut api, _) = fake_spec("api", &[]);
    api.healthy_dependencies = vec![ServiceId::new("db")];
    manager.register(db).await.unwrap();

    let error = manager.register(api).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidConfig);
    assert_eq!(
        error.service_id.as_ref().map(ServiceId::as_str),
        Some("api")
    );
}

#[tokio::test]
async fn health_requirement_on_a_dependency_without_a_probe_is_rejected() {
    let manager = manager();
    let (db, _db_controls) = fake_spec("db", &[]);
    let (mut api, api_controls) = fake_spec("api", &["db"]);
    api.healthy_dependencies = vec![ServiceId::new("db")];
    manager.register(db).await.unwrap();
    manager.register(api).await.unwrap();

    let error = manager.start("api").await.unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidConfig);
    assert_eq!(
        error.service_id.as_ref().map(ServiceId::as_str),
        Some("api")
    );
    assert_eq!(api_controls.starts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn explicit_restart_restarts_active_dependents() {
    let manager = manager();
    let (db, db_controls) = fake_spec("db", &[]);
    let (api, api_controls) = fake_spec("api", &["db"]);
    manager.register(db).await.unwrap();
    manager.register(api).await.unwrap();
    manager.start("api").await.unwrap();
    assert_eq!(db_controls.starts.load(Ordering::SeqCst), 1);
    assert_eq!(api_controls.starts.load(Ordering::SeqCst), 1);

    let restarted = manager.restart("db").await.unwrap();

    assert_eq!(restarted.snapshot.phase, ServicePhase::Running);
    assert_eq!(db_controls.starts.load(Ordering::SeqCst), 2);
    assert_eq!(api_controls.starts.load(Ordering::SeqCst), 2);
    assert_eq!(
        manager.status("api").await.unwrap().phase,
        ServicePhase::Running
    );
}

#[tokio::test]
async fn restart_propagation_can_be_disabled() {
    let manager = manager();
    let (mut db, db_controls) = fake_spec("db", &[]);
    db.restart_dependents = false;
    let (api, api_controls) = fake_spec("api", &["db"]);
    manager.register(db).await.unwrap();
    manager.register(api).await.unwrap();
    manager.start("api").await.unwrap();

    manager.restart("db").await.unwrap();

    assert_eq!(db_controls.starts.load(Ordering::SeqCst), 2);
    assert_eq!(api_controls.starts.load(Ordering::SeqCst), 1);
    assert_eq!(
        manager.status("api").await.unwrap().phase,
        ServicePhase::Running
    );
}

#[tokio::test]
async fn automatic_recovery_restarts_active_dependents() {
    let manager = manager();
    let (mut db, db_controls) = fake_spec("db", &[]);
    db.restart = RestartPolicy::Always;
    db.backoff = fast_backoff();
    let (api, api_controls) = fake_spec("api", &["db"]);
    manager.register(db).await.unwrap();
    manager.register(api).await.unwrap();
    manager.start("api").await.unwrap();

    trigger_exit(&db_controls, ExitReason::Failed);

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let db_starts = db_controls.starts.load(Ordering::SeqCst);
            let api_starts = api_controls.starts.load(Ordering::SeqCst);
            if db_starts == 2 && api_starts == 2 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("automatic recovery was not propagated to the dependent");

    assert_eq!(
        manager.status("db").await.unwrap().phase,
        ServicePhase::Running
    );
    assert_eq!(
        manager.status("api").await.unwrap().phase,
        ServicePhase::Running
    );
}

#[tokio::test]
async fn automatic_recovery_propagation_can_be_disabled() {
    let manager = manager();
    let (mut db, db_controls) = fake_spec("db", &[]);
    db.restart = RestartPolicy::Always;
    db.restart_dependents = false;
    db.backoff = fast_backoff();
    let (api, api_controls) = fake_spec("api", &["db"]);
    manager.register(db).await.unwrap();
    manager.register(api).await.unwrap();
    manager.start("api").await.unwrap();

    trigger_exit(&db_controls, ExitReason::Failed);

    tokio::time::timeout(Duration::from_secs(3), async {
        while db_controls.starts.load(Ordering::SeqCst) != 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("dependency did not recover");

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(db_controls.starts.load(Ordering::SeqCst), 2);
    assert_eq!(api_controls.starts.load(Ordering::SeqCst), 1);
    assert_eq!(
        manager.status("api").await.unwrap().phase,
        ServicePhase::Running
    );
}

#[tokio::test]
async fn automatic_recovery_requires_transitive_dependents() {
    let manager = manager();
    let (mut db, db_controls) = fake_spec("db", &[]);
    db.restart = RestartPolicy::OnFailure;
    db.backoff = fast_backoff();
    let (cache, cache_controls) = fake_spec("cache", &["db"]);
    let (api, api_controls) = fake_spec("api", &["cache"]);
    manager.register(db).await.unwrap();
    manager.register(cache).await.unwrap();
    manager.register(api).await.unwrap();
    manager.start("api").await.unwrap();

    trigger_exit(&db_controls, ExitReason::Failed);

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if cache_controls.starts.load(Ordering::SeqCst) == 2
                && api_controls.starts.load(Ordering::SeqCst) == 2
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("transitive dependents were not restarted");

    for id in ["db", "cache", "api"] {
        assert_eq!(
            manager.status(id).await.unwrap().phase,
            ServicePhase::Running
        );
    }
}
