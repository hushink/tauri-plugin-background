#![cfg(feature = "task")]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tauri_plugin_background::{
    BackgroundError, EventSink, ExitReason, ManagerConfig, ServiceEvent, ServiceManager,
    ServiceMeta, ServicePhase, ServiceSnapshot, StartOutcome, StopOutcome, TaskServiceBuilder,
};

struct NoopSink;

impl EventSink for NoopSink {
    fn emit(&self, _event: ServiceEvent) {}
}

fn meta(id: &str) -> ServiceMeta {
    ServiceMeta {
        id: id.into(),
        name: id.into(),
        kind: "task".into(),
        description: None,
        tags: vec![],
    }
}

fn manager() -> ServiceManager {
    ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default())
}

async fn wait_for_phase(
    manager: &ServiceManager,
    id: &str,
    phase: ServicePhase,
) -> ServiceSnapshot {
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
async fn task_completion_marks_service_stopped() {
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let done_rx = Arc::new(Mutex::new(Some(done_rx)));

    let spec = TaskServiceBuilder::new(meta("task"))
        .task(move |_ctx| {
            let done_rx = done_rx.lock().unwrap().take();
            async move {
                if let Some(done_rx) = done_rx {
                    let _ = done_rx.await;
                }
                Ok(())
            }
        })
        .build()
        .unwrap();

    let manager = manager();
    manager.register(spec).await.unwrap();
    let started = manager.start("task").await.unwrap();
    assert_eq!(started.outcome, StartOutcome::Started);

    done_tx.send(()).unwrap();
    let snapshot = wait_for_phase(&manager, "task", ServicePhase::Stopped).await;
    assert_eq!(
        snapshot.exit.as_ref().map(|exit| exit.reason),
        Some(ExitReason::Completed)
    );
}

#[tokio::test]
async fn task_stop_cancels_the_closure() {
    let cancelled = Arc::new(AtomicBool::new(false));
    let task_cancelled = cancelled.clone();

    let spec = TaskServiceBuilder::new(meta("task"))
        .task(move |ctx| {
            let cancelled = task_cancelled.clone();
            async move {
                tokio::select! {
                    _ = ctx.cancel.cancelled() => {
                        cancelled.store(true, Ordering::SeqCst);
                    }
                    _ = tokio::time::sleep(Duration::from_secs(30)) => {}
                }
                Ok(())
            }
        })
        .build()
        .unwrap();

    let manager = manager();
    manager.register(spec).await.unwrap();
    manager.start("task").await.unwrap();

    let stopped = manager.stop("task").await.unwrap();
    assert_eq!(stopped.outcome, StopOutcome::Stopped);
    assert_eq!(stopped.snapshot.phase, ServicePhase::Stopped);
    assert!(cancelled.load(Ordering::SeqCst));
}

#[tokio::test]
async fn task_panic_marks_service_failed() {
    let spec = TaskServiceBuilder::new(meta("task"))
        .task(|_ctx| async {
            panic!("task exploded");
            #[allow(unreachable_code)]
            Ok::<(), BackgroundError>(())
        })
        .build()
        .unwrap();

    let manager = manager();
    manager.register(spec).await.unwrap();
    manager.start("task").await.unwrap();

    let snapshot = wait_for_phase(&manager, "task", ServicePhase::Failed).await;
    assert_eq!(
        snapshot.exit.as_ref().map(|exit| exit.reason),
        Some(ExitReason::Failed)
    );
}
