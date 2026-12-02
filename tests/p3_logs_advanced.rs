use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundConfig, BackgroundError, ErrorCode, EventSink, LogBuffer, LogStream, ManagerConfig,
    RunningService, Service, ServiceContext, ServiceEvent, ServiceId, ServiceLog, ServiceManager,
    ServiceMeta, ServiceSpec, StopMode,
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

struct DummyService {
    meta: ServiceMeta,
}

#[async_trait]
impl Service for DummyService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        _ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        Ok(Box::new(DummyRunning))
    }
}

fn dummy_spec(id: &str) -> ServiceSpec {
    ServiceSpec::new(Arc::new(DummyService {
        meta: ServiceMeta {
            id: ServiceId::new(id),
            name: id.into(),
            kind: "dummy".into(),
            description: None,
            tags: vec![],
        },
    }))
}

fn log(id: &str, line: &str, timestamp: u64) -> ServiceLog {
    ServiceLog {
        id: ServiceId::new(id),
        stream: LogStream::Stdout,
        line: line.into(),
        timestamp,
    }
}

fn temp_dir(name: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "tauri-plugin-background-logs-advanced-{}-{name}-{nonce}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn line_count(path: &Path) -> usize {
    std::fs::read_to_string(path)
        .map(|content| content.lines().count())
        .unwrap_or_default()
}

fn wait_until(mut condition: impl FnMut() -> bool) {
    for _ in 0..100 {
        if condition() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("condition was not met");
}

#[test]
fn disk_logs_are_loaded_after_reopening_and_cleared_memory_stays_clear() {
    let dir = temp_dir("reload");
    let id = ServiceId::new("svc");
    let path = dir.join("svc.log");

    {
        let buffer = LogBuffer::with_file_options(10, &dir, 1_000_000).unwrap();
        buffer.record(log("svc", "one", 1));
        buffer.record(log("svc", "two", 2));
        buffer.record(log("svc", "three", 3));
        wait_until(|| line_count(&path) >= 3);
    }
    std::thread::sleep(Duration::from_millis(50));

    let buffer = LogBuffer::with_file_options(10, &dir, 1_000_000).unwrap();
    let lines = buffer.get(&id, None);
    assert_eq!(
        lines
            .iter()
            .map(|log| log.line.as_str())
            .collect::<Vec<_>>(),
        vec!["one", "two", "three"]
    );

    let since = buffer.get_since(&id, 1, None);
    assert_eq!(
        since
            .iter()
            .map(|log| log.line.as_str())
            .collect::<Vec<_>>(),
        vec!["two", "three"]
    );

    buffer.clear(&id);
    assert!(buffer.get(&id, None).is_empty());
    buffer.record(log("svc", "new", 4));
    assert_eq!(
        buffer
            .get(&id, None)
            .iter()
            .map(|log| log.line.as_str())
            .collect::<Vec<_>>(),
        vec!["new"]
    );
}

#[test]
fn log_rotation_keeps_one_backup_and_history_spans_both_files() {
    let dir = temp_dir("rotate");
    let id = ServiceId::new("rot");
    let current = dir.join("rot.log");
    let backup = dir.join("rot.1.log");

    let buffer = LogBuffer::with_file_options(10, &dir, 150).unwrap();
    for index in 1..=5 {
        buffer.record(log("rot", &format!("line-{index}"), index));
    }
    wait_until(|| backup.exists() && line_count(&current) + line_count(&backup) >= 5);
    drop(buffer);
    std::thread::sleep(Duration::from_millis(50));

    let reopened = LogBuffer::with_file_options(10, &dir, 1_000_000).unwrap();
    let lines = reopened.get(&id, None);
    assert_eq!(lines.len(), 5);
    assert_eq!(lines[0].line, "line-1");
    assert_eq!(lines[4].line, "line-5");

    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn manager_logs_since_advances_a_cursor() {
    let logs = Arc::new(LogBuffer::new(10));
    let manager =
        ServiceManager::new_with_logs(Arc::new(NoopSink), ManagerConfig::default(), logs.clone());
    manager.register(dummy_spec("svc")).await.unwrap();
    logs.record(log("svc", "one", 1));
    logs.record(log("svc", "two", 2));
    logs.record(log("svc", "three", 3));

    let next = manager.logs_since("svc", 1, Some(1)).await.unwrap();
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].line, "two");

    let rest = manager.logs_since("svc", 1, None).await.unwrap();
    assert_eq!(
        rest.iter().map(|log| log.line.as_str()).collect::<Vec<_>>(),
        vec!["two", "three"]
    );

    assert_eq!(
        manager
            .logs_since("missing", 0, None)
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
}

#[test]
fn config_parses_log_rotation_and_history_capacity() {
    let defaults = BackgroundConfig::default();
    assert_eq!(defaults.log_max_file_bytes, 10_000_000);
    assert_eq!(defaults.history_capacity, 200);

    let config: BackgroundConfig = serde_json::from_value(serde_json::json!({
        "logMaxFileBytes": 4096,
        "historyCapacity": 25
    }))
    .unwrap();
    assert_eq!(config.log_max_file_bytes, 4096);
    assert_eq!(config.history_capacity, 25);
    config.validate().unwrap();

    let invalid: BackgroundConfig =
        serde_json::from_value(serde_json::json!({ "historyCapacity": 0 })).unwrap();
    assert_eq!(
        invalid.validate().unwrap_err().code,
        ErrorCode::InvalidConfig
    );
}
