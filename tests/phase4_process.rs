#![cfg(feature = "process")]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tauri_plugin_background::{
    EventSink, ExitReason, ManagerConfig, ProcessGraceful, ProcessServiceBuilder, ServiceEvent,
    ServiceManager, ServiceMeta, ServicePhase, ServiceSnapshot, StartOutcome, StopOutcome,
};

struct RecordingSink {
    events: Mutex<Vec<ServiceEvent>>,
}

impl RecordingSink {
    fn new() -> Self {
        Self {
            events: Mutex::new(Vec::new()),
        }
    }

    fn events(&self) -> Vec<ServiceEvent> {
        self.events.lock().unwrap().clone()
    }
}

impl EventSink for RecordingSink {
    fn emit(&self, event: ServiceEvent) {
        self.events.lock().unwrap().push(event);
    }
}

fn meta(id: &str) -> ServiceMeta {
    ServiceMeta {
        id: id.into(),
        name: id.into(),
        kind: "process".into(),
        description: None,
        tags: vec![],
    }
}

fn manager(sink: Arc<RecordingSink>) -> ServiceManager {
    ServiceManager::new(sink, ManagerConfig::default())
}

async fn wait_for_phase(
    manager: &ServiceManager,
    id: &str,
    phase: ServicePhase,
) -> ServiceSnapshot {
    tokio::time::timeout(Duration::from_secs(3), async {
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

async fn wait_for_logs(sink: &RecordingSink, stdout: &str, stderr: &str) {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let events = sink.events();
            let has_stdout = events.iter().any(|event| {
                matches!(
                    event,
                    ServiceEvent::Log { line, .. } if line.contains(stdout)
                )
            });
            let has_stderr = events.iter().any(|event| {
                matches!(
                    event,
                    ServiceEvent::Log { line, .. } if line.contains(stderr)
                )
            });
            if has_stdout && has_stderr {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("timed out waiting for logs")
}

#[tokio::test]
async fn process_prints_logs_and_can_be_killed() {
    let sink = Arc::new(RecordingSink::new());
    let manager = manager(sink.clone());
    let spec = ProcessServiceBuilder::new(meta("proc"), env!("CARGO_BIN_EXE_process-fixture"))
        .args(["--print", "--sleep", "30000"])
        .build();
    manager.register(spec).await.unwrap();

    let started = manager.start("proc").await.unwrap();
    assert_eq!(started.outcome, StartOutcome::Started);
    assert_eq!(started.snapshot.phase, ServicePhase::Running);
    assert!(started.snapshot.pid.is_some());

    wait_for_logs(&sink, "hello stdout", "hello stderr").await;

    let killed = manager.kill("proc").await.unwrap();
    assert_eq!(killed.outcome, StopOutcome::Stopped);
    assert_eq!(killed.snapshot.phase, ServicePhase::Stopped);
}

#[tokio::test]
async fn process_exit_code_is_reported() {
    let sink = Arc::new(RecordingSink::new());
    let manager = manager(sink);
    let spec = ProcessServiceBuilder::new(meta("proc"), env!("CARGO_BIN_EXE_process-fixture"))
        .args(["--exit", "7"])
        .build();
    manager.register(spec).await.unwrap();

    let _ = manager.start("proc").await;
    let snapshot = wait_for_phase(&manager, "proc", ServicePhase::Failed).await;
    assert_eq!(snapshot.exit.as_ref().and_then(|exit| exit.code), Some(7));
}

#[tokio::test]
async fn process_graceful_stdin_close_stops_the_child() {
    let sink = Arc::new(RecordingSink::new());
    let manager = manager(sink);
    let spec = ProcessServiceBuilder::new(meta("proc"), env!("CARGO_BIN_EXE_process-fixture"))
        .arg("--read-stdin")
        .graceful(ProcessGraceful::StdinClose)
        .build();
    manager.register(spec).await.unwrap();

    manager.start("proc").await.unwrap();
    let stopped = manager.stop("proc").await.unwrap();
    assert_eq!(stopped.outcome, StopOutcome::Stopped);
    assert_eq!(stopped.snapshot.phase, ServicePhase::Stopped);
}

#[cfg(windows)]
fn process_is_alive(pid: u32) -> bool {
    let output = std::process::Command::new("tasklist")
        .args(["/FI", &format!("PID eq {pid}"), "/NH"])
        .output();
    match output {
        Ok(output) => String::from_utf8_lossy(&output.stdout).contains(&pid.to_string()),
        Err(_) => false,
    }
}

#[cfg(unix)]
fn process_is_alive(pid: u32) -> bool {
    std::process::Command::new("kill")
        .arg("-0")
        .arg(pid.to_string())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

async fn wait_for_child_pid(sink: &RecordingSink) -> u32 {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            for event in sink.events() {
                if let ServiceEvent::Log { line, .. } = event
                    && let Some(value) = line.trim().strip_prefix("child=")
                    && let Ok(pid) = value.parse::<u32>()
                {
                    return pid;
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("timed out waiting for child pid")
}

#[tokio::test]
async fn process_tree_is_terminated_on_force_stop() {
    let sink = Arc::new(RecordingSink::new());
    let manager = manager(sink.clone());
    let spec = ProcessServiceBuilder::new(meta("proc"), env!("CARGO_BIN_EXE_process-fixture"))
        .arg("--spawn-child")
        .build();
    manager.register(spec).await.unwrap();
    manager.start("proc").await.unwrap();

    let child_pid = wait_for_child_pid(&sink).await;
    assert!(process_is_alive(child_pid), "child should be alive");

    manager.kill("proc").await.unwrap();

    tokio::time::timeout(Duration::from_secs(3), async {
        while process_is_alive(child_pid) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("child process survived tree kill");
}

#[tokio::test]
async fn process_force_stop_reports_killed_exit() {
    let sink = Arc::new(RecordingSink::new());
    let manager = manager(sink);
    let spec = ProcessServiceBuilder::new(meta("proc"), env!("CARGO_BIN_EXE_process-fixture"))
        .args(["--sleep", "30000"])
        .build();
    manager.register(spec).await.unwrap();
    manager.start("proc").await.unwrap();

    let killed = manager.kill("proc").await.unwrap();
    assert_eq!(killed.outcome, StopOutcome::Stopped);
    assert_eq!(
        killed.snapshot.exit.as_ref().map(|exit| exit.reason),
        Some(ExitReason::Killed)
    );
}
