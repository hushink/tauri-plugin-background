use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundConfig, BackgroundError, ErrorCode, EventSink, LogBuffer, LogStream, ManagerConfig,
    RunningService, Service, ServiceContext, ServiceEvent, ServiceFactory, ServiceId, ServiceLog,
    ServiceManager, ServiceMeta, ServiceSpec, StopMode,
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
    let meta = ServiceMeta {
        id: ServiceId::new(id),
        name: id.into(),
        kind: "dummy".into(),
        description: None,
        tags: vec![],
    };
    ServiceSpec::new(Arc::new(DummyService { meta }))
}

fn log(id: &str, stream: LogStream, line: &str, timestamp: u64) -> ServiceLog {
    ServiceLog {
        id: ServiceId::new(id),
        stream,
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
        "tauri-plugin-background-logs-{}-{name}-{nonce}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn wait_for_file(path: &PathBuf) -> String {
    for _ in 0..100 {
        if let Ok(content) = std::fs::read_to_string(path)
            && !content.is_empty()
        {
            return content;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("log file was not written: {}", path.display());
}

fn wait_for_log_path(dir: &PathBuf) -> PathBuf {
    for _ in 0..100 {
        let mut logs: Vec<PathBuf> = std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|entry| {
                let path = entry.ok()?.path();
                if path.extension().and_then(|extension| extension.to_str()) == Some("log") {
                    Some(path)
                } else {
                    None
                }
            })
            .collect();
        if let Some(path) = logs.pop() {
            return path;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("no log file was written in {}", dir.display());
}

#[test]
fn ring_buffer_keeps_latest_lines_per_service() {
    let buffer = LogBuffer::new(3);
    for (index, line) in ["one", "two", "three", "four"].into_iter().enumerate() {
        buffer.record(log("svc", LogStream::Stdout, line, index as u64 + 1));
    }
    buffer.record(log("other", LogStream::Stderr, "other-line", 10));

    let lines = buffer.get(&ServiceId::new("svc"), None);
    assert_eq!(
        lines
            .iter()
            .map(|log| log.line.as_str())
            .collect::<Vec<_>>(),
        vec!["two", "three", "four"]
    );
    assert_eq!(buffer.len(&ServiceId::new("svc")), 3);
    assert_eq!(buffer.get(&ServiceId::new("other"), None).len(), 1);
}

#[test]
fn ring_buffer_limit_and_clear_are_per_service() {
    let buffer = LogBuffer::new(10);
    for (index, line) in ["one", "two", "three"].into_iter().enumerate() {
        buffer.record(log("svc", LogStream::Stdout, line, index as u64 + 1));
    }
    buffer.record(log("other", LogStream::Stdout, "keep", 9));

    let latest = buffer.get(&ServiceId::new("svc"), Some(1));
    assert_eq!(latest.len(), 1);
    assert_eq!(latest[0].line, "three");
    assert!(buffer.get(&ServiceId::new("svc"), Some(0)).is_empty());

    buffer.clear(&ServiceId::new("svc"));
    assert!(buffer.get(&ServiceId::new("svc"), None).is_empty());
    assert_eq!(buffer.get(&ServiceId::new("other"), None).len(), 1);

    buffer.clear_all();
    assert_eq!(buffer.get(&ServiceId::new("other"), None).len(), 0);
}

#[test]
fn log_files_are_persisted_as_json_lines_with_safe_names() {
    let dir = temp_dir("persist");
    let buffer = LogBuffer::with_file_dir(10, &dir).unwrap();
    buffer.record(log("svc/evil", LogStream::Stdout, "one", 1));
    buffer.record(log("svc/evil", LogStream::Stderr, "two", 2));

    let path = wait_for_log_path(&dir);
    let name = path.file_name().and_then(|name| name.to_str()).unwrap();
    assert!(
        name.starts_with("svc_evil-"),
        "unsafe ids keep a readable prefix plus a stable hash: {name}"
    );
    assert!(name.ends_with(".log"));

    let content = wait_for_file(&path);
    let lines: Vec<ServiceLog> = content
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0].line, "one");
    assert_eq!(lines[0].stream, LogStream::Stdout);
    assert_eq!(lines[1].line, "two");
    assert_eq!(lines[1].stream, LogStream::Stderr);
    assert!(!dir.join("svc").exists());

    drop(buffer);
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn manager_queries_and_clears_logs_for_known_services() {
    let logs = Arc::new(LogBuffer::new(10));
    let manager =
        ServiceManager::new_with_logs(Arc::new(NoopSink), ManagerConfig::default(), logs.clone());
    manager.register(dummy_spec("svc")).await.unwrap();
    manager.register(dummy_spec("other")).await.unwrap();

    logs.record(log("svc", LogStream::Stdout, "one", 1));
    logs.record(log("svc", LogStream::Stdout, "two", 2));
    logs.record(log("other", LogStream::Stdout, "other", 3));

    let lines = manager.logs("svc", None).await.unwrap();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[1].line, "two");

    let latest = manager.logs("svc", Some(1)).await.unwrap();
    assert_eq!(latest.len(), 1);
    assert_eq!(latest[0].line, "two");

    manager.clear_logs("svc").await.unwrap();
    assert!(manager.logs("svc", None).await.unwrap().is_empty());
    assert_eq!(manager.logs("other", None).await.unwrap().len(), 1);

    manager.clear_all_logs().await;
    assert!(manager.logs("other", None).await.unwrap().is_empty());
}

struct DynamicFactory;

impl ServiceFactory for DynamicFactory {
    fn kind(&self) -> &'static str {
        "dummy"
    }

    fn allows_dynamic_create(&self) -> bool {
        true
    }

    fn create(
        &self,
        id: ServiceId,
        _config: serde_json::Value,
    ) -> Result<ServiceSpec, BackgroundError> {
        Ok(dummy_spec(id.as_str()))
    }
}

#[tokio::test]
async fn removing_a_dynamic_service_clears_its_logs() {
    let logs = Arc::new(LogBuffer::new(10));
    let manager =
        ServiceManager::new_with_logs(Arc::new(NoopSink), ManagerConfig::default(), logs.clone());
    manager
        .register_factory(Arc::new(DynamicFactory))
        .await
        .unwrap();
    manager
        .create(ServiceId::new("dyn"), "dummy", serde_json::json!({}))
        .await
        .unwrap();
    logs.record(log("dyn", LogStream::Stdout, "line", 1));
    assert_eq!(manager.logs("dyn", None).await.unwrap().len(), 1);

    manager.remove("dyn").await.unwrap();
    assert!(
        manager
            .log_buffer()
            .get(&ServiceId::new("dyn"), None)
            .is_empty()
    );
}

#[tokio::test]
async fn manager_logs_require_a_registered_service() {
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());

    assert_eq!(
        manager.logs("missing", None).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    assert_eq!(
        manager.clear_logs("missing").await.unwrap_err().code,
        ErrorCode::NotFound
    );
}

#[test]
fn background_config_parses_log_settings_and_rejects_zero_capacity() {
    let defaults = BackgroundConfig::default();
    assert_eq!(defaults.log_capacity, 500);
    assert_eq!(defaults.log_dir, None);

    let config: BackgroundConfig = serde_json::from_value(serde_json::json!({
        "logCapacity": 25,
        "logDir": "logs/background"
    }))
    .unwrap();
    assert_eq!(config.log_capacity, 25);
    assert_eq!(config.log_dir.as_deref(), Some("logs/background"));
    config.validate().unwrap();

    let invalid: BackgroundConfig =
        serde_json::from_value(serde_json::json!({ "logCapacity": 0 })).unwrap();
    assert_eq!(
        invalid.validate().unwrap_err().code,
        ErrorCode::InvalidConfig
    );
}

#[test]
fn default_permissions_include_read_only_logs() {
    let default = include_str!("../permissions/default.toml");
    assert!(default.contains("allow-logs"));
    assert!(!default.contains("allow-clear-logs"));
}
