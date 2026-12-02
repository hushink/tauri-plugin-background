use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, EventSink, ExitReason, ManagerConfig, RestartPolicy, RunningInfo,
    RunningService, RuntimeMetrics, RuntimeMetricsHandle, Service, ServiceContext, ServiceEvent,
    ServiceExit, ServiceId, ServiceManager, ServiceMeta, ServiceMetrics, ServicePhase, ServiceSpec,
    StopMode,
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
    exit_tx: Mutex<Option<tokio::sync::oneshot::Sender<ServiceExit>>>,
    metrics: RuntimeMetricsHandle,
}

struct FakeRunning {
    exit_rx: Option<tokio::sync::oneshot::Receiver<ServiceExit>>,
    alive: Arc<AtomicBool>,
    metrics: RuntimeMetricsHandle,
}

#[async_trait]
impl RunningService for FakeRunning {
    async fn stop(&mut self, _mode: StopMode) -> Result<(), BackgroundError> {
        self.alive.store(false, Ordering::SeqCst);
        Ok(())
    }

    async fn wait(&mut self) -> ServiceExit {
        match self.exit_rx.take() {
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
        RunningInfo {
            pid: Some(4242),
            started_at: Some(now_ms()),
            metrics: None,
            alive: self.alive.load(Ordering::SeqCst),
        }
    }

    fn metrics_handle(&self) -> Option<RuntimeMetricsHandle> {
        Some(self.metrics.clone())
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
        *self.controls.exit_tx.lock().unwrap() = Some(exit_tx);
        Ok(Box::new(FakeRunning {
            exit_rx: Some(exit_rx),
            alive: Arc::new(AtomicBool::new(true)),
            metrics: self.controls.metrics.clone(),
        }))
    }
}

fn fake_spec(id: &str) -> (ServiceSpec, Arc<Controls>) {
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
    (ServiceSpec::new(Arc::new(service)), controls)
}

fn manager() -> ServiceManager {
    ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default())
}

async fn wait_for_phase(manager: &ServiceManager, id: &str, phase: ServicePhase) {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if manager.status(id).await.unwrap().phase == phase {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("timed out waiting for phase");
}

#[tokio::test]
async fn metrics_report_runtime_values_for_a_running_service() {
    let manager = manager();
    let (spec, controls) = fake_spec("svc");
    *controls.metrics.lock().unwrap() = RuntimeMetrics {
        cpu_percent: Some(12.5),
        memory_bytes: Some(8 * 1024 * 1024),
    };
    manager.register(spec).await.unwrap();
    manager.start("svc").await.unwrap();

    let metrics = manager.metrics("svc").await.unwrap();
    assert_eq!(metrics.id.as_str(), "svc");
    assert_eq!(metrics.phase, ServicePhase::Running);
    assert!(metrics.pid.is_some());
    assert!(metrics.uptime_ms.is_some());
    assert_eq!(metrics.restart_count, 0);
    assert_eq!(metrics.last_exit_code, None);
    assert_eq!(metrics.cpu_percent, Some(12.5));
    assert_eq!(metrics.memory_bytes, Some(8 * 1024 * 1024));
}

#[tokio::test]
async fn metrics_report_the_last_exit_code_after_failure() {
    let manager = manager();
    let (spec, controls) = fake_spec("svc");
    manager.register(spec).await.unwrap();
    manager.start("svc").await.unwrap();

    controls
        .exit_tx
        .lock()
        .unwrap()
        .take()
        .unwrap()
        .send(ServiceExit {
            code: Some(7),
            signal: None,
            reason: ExitReason::Exited,
            at: now_ms(),
        })
        .unwrap();
    wait_for_phase(&manager, "svc", ServicePhase::Failed).await;

    let metrics = manager.metrics("svc").await.unwrap();
    assert_eq!(metrics.phase, ServicePhase::Failed);
    assert_eq!(metrics.last_exit_code, Some(7));
    assert_eq!(metrics.cpu_percent, None);
    assert_eq!(metrics.memory_bytes, None);
}

#[tokio::test]
async fn metrics_count_manual_restarts() {
    let manager = manager();
    let (spec, _) = fake_spec("svc");
    manager.register(spec).await.unwrap();
    manager.start("svc").await.unwrap();

    manager.restart("svc").await.unwrap();

    let metrics = manager.metrics("svc").await.unwrap();
    assert_eq!(metrics.phase, ServicePhase::Running);
    assert_eq!(metrics.restart_count, 1);
}

#[tokio::test]
async fn metrics_count_automatic_restarts() {
    let manager = manager();
    let (mut spec, controls) = fake_spec("svc");
    spec.restart = RestartPolicy::OnFailure;
    spec.backoff.initial = Duration::from_millis(10);
    spec.backoff.max = Duration::from_millis(10);
    spec.backoff.jitter = 0.0;
    spec.max_attempts = 5;
    manager.register(spec).await.unwrap();
    manager.start("svc").await.unwrap();

    controls
        .exit_tx
        .lock()
        .unwrap()
        .take()
        .unwrap()
        .send(ServiceExit {
            code: Some(9),
            signal: None,
            reason: ExitReason::Exited,
            at: now_ms(),
        })
        .unwrap();

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if controls.starts.load(Ordering::SeqCst) >= 2
                && manager.status("svc").await.unwrap().phase == ServicePhase::Running
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("service did not restart");

    let metrics = manager.metrics("svc").await.unwrap();
    assert_eq!(metrics.restart_count, 1);
    assert_eq!(metrics.phase, ServicePhase::Running);
}

#[tokio::test]
async fn metrics_require_a_registered_service() {
    let manager = manager();
    let err = manager.metrics("missing").await.unwrap_err();
    assert_eq!(err.code, tauri_plugin_background::ErrorCode::NotFound);
}

#[test]
fn default_permissions_include_read_only_metrics() {
    let default = include_str!("../permissions/default.toml");
    assert!(default.contains("allow-metrics"));
}

#[test]
fn service_metrics_serializes_in_camel_case() {
    let metrics = ServiceMetrics {
        id: ServiceId::new("svc"),
        phase: ServicePhase::Running,
        health: tauri_plugin_background::HealthStatus::Healthy,
        pid: Some(42),
        uptime_ms: Some(1_000),
        restart_count: 2,
        last_exit_code: Some(3),
        cpu_percent: Some(1.5),
        memory_bytes: Some(1024),
    };
    let value = serde_json::to_value(&metrics).unwrap();
    assert_eq!(value["id"], "svc");
    assert_eq!(value["uptimeMs"], 1_000);
    assert_eq!(value["restartCount"], 2);
    assert_eq!(value["lastExitCode"], 3);
    assert_eq!(value["cpuPercent"], 1.5);
    assert_eq!(value["memoryBytes"], 1024);
}

#[cfg(all(feature = "process", feature = "metrics"))]
fn process_meta(id: &str) -> ServiceMeta {
    ServiceMeta {
        id: ServiceId::new(id),
        name: id.into(),
        kind: "process".into(),
        description: None,
        tags: vec![],
    }
}

#[cfg(all(feature = "process", feature = "metrics"))]
#[tokio::test]
async fn process_metrics_include_cpu_memory_and_pid() {
    let manager = manager();
    let spec = tauri_plugin_background::ProcessServiceBuilder::new(
        process_meta("proc"),
        env!("CARGO_BIN_EXE_process-fixture"),
    )
    .args(["--sleep", "30000"])
    .build();
    manager.register(spec).await.unwrap();
    manager.start("proc").await.unwrap();

    let metrics = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let metrics = manager.metrics("proc").await.unwrap();
            if metrics.memory_bytes.is_some() && metrics.uptime_ms.is_some() {
                return metrics;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("process metrics were not sampled");

    assert!(metrics.pid.is_some());
    assert!(metrics.cpu_percent.is_some());
    assert!(metrics.memory_bytes.unwrap() > 0);
    manager.kill("proc").await.unwrap();
}

#[cfg(all(feature = "process", feature = "metrics"))]
#[tokio::test]
async fn process_metrics_report_the_exit_code() {
    let manager = manager();
    let spec = tauri_plugin_background::ProcessServiceBuilder::new(
        process_meta("proc"),
        env!("CARGO_BIN_EXE_process-fixture"),
    )
    .args(["--exit", "7"])
    .build();
    manager.register(spec).await.unwrap();
    manager.start("proc").await.unwrap();
    wait_for_phase(&manager, "proc", ServicePhase::Failed).await;

    let metrics = manager.metrics("proc").await.unwrap();
    assert_eq!(metrics.last_exit_code, Some(7));
}
