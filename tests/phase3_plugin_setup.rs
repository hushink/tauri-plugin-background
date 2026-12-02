use std::sync::Arc;

use async_trait::async_trait;
use tauri::Manager;
use tauri_plugin_background::{
    Background, BackgroundBuilder, BackgroundError, LogStream, RunningService, Service,
    ServiceContext, ServiceEvent, ServiceFactory, ServiceId, ServiceMeta, ServicePhase,
    ServiceSnapshot, ServiceSpec, StartOutcome, StopMode, StopOutcome,
};

struct TestRunning;

#[async_trait]
impl RunningService for TestRunning {
    async fn stop(&mut self, _mode: StopMode) -> Result<(), BackgroundError> {
        Ok(())
    }
}

struct TestService {
    meta: ServiceMeta,
}

#[async_trait]
impl Service for TestService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        _ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        Ok(Box::new(TestRunning))
    }
}

struct TestFactory;

impl ServiceFactory for TestFactory {
    fn kind(&self) -> &'static str {
        "test"
    }

    fn create(
        &self,
        id: ServiceId,
        _config: serde_json::Value,
    ) -> Result<ServiceSpec, BackgroundError> {
        Ok(ServiceSpec::new(Arc::new(TestService {
            meta: ServiceMeta {
                id,
                name: "Test".into(),
                kind: "test".into(),
                description: None,
                tags: vec![],
            },
        })))
    }
}

struct LoggingService {
    meta: ServiceMeta,
}

#[async_trait]
impl Service for LoggingService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        ctx.events.emit(ServiceEvent::Log {
            id: ctx.id.clone(),
            stream: LogStream::Stdout,
            line: "hello-log".into(),
            timestamp: 42,
        });
        Ok(Box::new(TestRunning))
    }
}

struct LoggingFactory;

impl ServiceFactory for LoggingFactory {
    fn kind(&self) -> &'static str {
        "logging"
    }

    fn create(
        &self,
        id: ServiceId,
        _config: serde_json::Value,
    ) -> Result<ServiceSpec, BackgroundError> {
        Ok(ServiceSpec::new(Arc::new(LoggingService {
            meta: ServiceMeta {
                id,
                name: "Logging".into(),
                kind: "logging".into(),
                description: None,
                tags: vec![],
            },
        })))
    }
}

fn logging_app() -> tauri::App<tauri::test::MockRuntime> {
    tauri::test::mock_builder()
        .plugin(
            BackgroundBuilder::<tauri::test::MockRuntime>::new()
                .register_factory(|_app| Arc::new(LoggingFactory))
                .register_service(|_app| {
                    LoggingFactory
                        .create(ServiceId::new("logsvc"), serde_json::json!({}))
                        .unwrap()
                })
                .build(),
        )
        .build(tauri::test::mock_context(tauri::test::noop_assets()))
        .unwrap()
}

#[test]
fn plugin_records_and_queries_logs_end_to_end() {
    let app = logging_app();
    let background = app.state::<Background<tauri::test::MockRuntime>>();

    tauri::async_runtime::block_on(background.start("logsvc")).unwrap();

    let logs = tauri::async_runtime::block_on(background.logs("logsvc", None)).unwrap();
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].id.as_str(), "logsvc");
    assert_eq!(logs[0].stream, LogStream::Stdout);
    assert_eq!(logs[0].line, "hello-log");
    assert_eq!(logs[0].timestamp, 42);

    tauri::async_runtime::block_on(background.clear_logs("logsvc")).unwrap();
    assert!(
        tauri::async_runtime::block_on(background.logs("logsvc", None))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn state_commands_are_invocable_through_ipc_when_allowed() {
    let mut context = tauri::test::mock_context(tauri::test::noop_assets());
    for command in ["state", "states", "disable", "enable"] {
        context.runtime_authority_mut().__allow_command(
            format!("plugin:background|{command}"),
            tauri::utils::acl::ExecutionContext::Local,
        );
    }

    let app = tauri::test::mock_builder()
        .plugin(
            BackgroundBuilder::<tauri::test::MockRuntime>::new()
                .register_service(|_app| {
                    TestFactory
                        .create(ServiceId::new("svc"), serde_json::json!({}))
                        .unwrap()
                })
                .build(),
        )
        .build(context)
        .unwrap();
    let background = app.state::<Background<tauri::test::MockRuntime>>();
    tauri::async_runtime::block_on(background.start("svc")).unwrap();

    let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
        .build()
        .unwrap();
    let url = if cfg!(any(windows, target_os = "android")) {
        "http://tauri.localhost"
    } else {
        "tauri://localhost"
    };
    let invoke = |cmd: &str, body: serde_json::Value| {
        tauri::test::get_ipc_response(
            &webview,
            tauri::webview::InvokeRequest {
                cmd: format!("plugin:background|{cmd}"),
                callback: tauri::ipc::CallbackFn(0),
                error: tauri::ipc::CallbackFn(1),
                url: url.parse().unwrap(),
                body: tauri::ipc::InvokeBody::Json(body),
                headers: Default::default(),
                invoke_key: tauri::test::INVOKE_KEY.to_string(),
            },
        )
        .unwrap()
    };

    let disabled: tauri_plugin_background::ServiceControlState =
        invoke("disable", serde_json::json!({ "id": "svc" }))
            .deserialize()
            .unwrap();
    assert!(!disabled.enabled);
    assert_eq!(
        tauri::async_runtime::block_on(background.start("svc"))
            .unwrap_err()
            .code,
        tauri_plugin_background::ErrorCode::Disabled
    );

    let state: tauri_plugin_background::ServiceControlState =
        invoke("state", serde_json::json!({ "id": "svc" }))
            .deserialize()
            .unwrap();
    assert!(!state.enabled);

    let enabled: tauri_plugin_background::ServiceControlState =
        invoke("enable", serde_json::json!({ "id": "svc" }))
            .deserialize()
            .unwrap();
    assert!(enabled.enabled);

    let states: Vec<tauri_plugin_background::ServiceControlState> =
        invoke("states", serde_json::json!({}))
            .deserialize()
            .unwrap();
    assert_eq!(states.len(), 1);
    assert!(states[0].enabled);
}

#[test]
fn watched_config_file_applies_add_update_and_remove() {
    let dir = std::env::temp_dir().join(format!(
        "tauri-plugin-background-watch-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("services.json");
    std::fs::write(
        &path,
        serde_json::json!({
            "services": [{
                "id": "watched",
                "kind": "test",
                "name": "v1",
                "config": {}
            }]
        })
        .to_string(),
    )
    .unwrap();

    let mut context = tauri::test::mock_context(tauri::test::noop_assets());
    context.config_mut().plugins.0.insert(
        "background".into(),
        serde_json::json!({
            "configFile": path.to_string_lossy(),
            "configWatchIntervalMs": 20,
            "sharedRegistryPath": dir.join("registry.json").to_string_lossy()
        }),
    );

    let app = tauri::test::mock_builder()
        .plugin(
            BackgroundBuilder::<tauri::test::MockRuntime>::new()
                .register_factory(|_app| Arc::new(TestFactory))
                .build(),
        )
        .build(context)
        .unwrap();

    let background = app.state::<Background<tauri::test::MockRuntime>>();
    let initial = tauri::async_runtime::block_on(background.status("watched")).unwrap();
    assert_eq!(initial.meta.name, "v1");
    tauri::async_runtime::block_on(background.start("watched")).unwrap();

    std::fs::write(
        &path,
        serde_json::json!({
            "services": [{
                "id": "watched",
                "kind": "test",
                "name": "v2",
                "config": {}
            }]
        })
        .to_string(),
    )
    .unwrap();
    let mut updated = false;
    for _ in 0..100 {
        if let Ok(snapshot) = tauri::async_runtime::block_on(background.status("watched"))
            && snapshot.meta.name == "v2"
            && snapshot.phase == ServicePhase::Running
        {
            updated = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert!(updated, "watched service was not updated");

    std::fs::write(&path, serde_json::json!({ "services": [] }).to_string()).unwrap();
    let mut removed = false;
    for _ in 0..100 {
        if tauri::async_runtime::block_on(background.status("watched")).is_err() {
            removed = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert!(removed, "watched service was not removed");

    drop(app);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn plugin_persists_logs_to_configured_directory() {
    let log_dir = std::env::temp_dir().join(format!(
        "tauri-plugin-background-plugin-logs-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&log_dir);

    let mut context = tauri::test::mock_context(tauri::test::noop_assets());
    context.config_mut().plugins.0.insert(
        "background".into(),
        serde_json::json!({
            "logCapacity": 10,
            "logDir": log_dir.to_string_lossy()
        }),
    );

    let app = tauri::test::mock_builder()
        .plugin(
            BackgroundBuilder::<tauri::test::MockRuntime>::new()
                .register_factory(|_app| Arc::new(LoggingFactory))
                .register_service(|_app| {
                    LoggingFactory
                        .create(ServiceId::new("logsvc"), serde_json::json!({}))
                        .unwrap()
                })
                .build(),
        )
        .build(context)
        .unwrap();

    let background = app.state::<Background<tauri::test::MockRuntime>>();
    tauri::async_runtime::block_on(background.start("logsvc")).unwrap();

    let path = log_dir.join("logsvc.log");
    let mut content = String::new();
    for _ in 0..100 {
        content = std::fs::read_to_string(&path).unwrap_or_default();
        if !content.is_empty() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert!(!content.is_empty(), "log file was not written");

    let first: tauri_plugin_background::ServiceLog =
        serde_json::from_str(content.lines().next().expect("one log line")).unwrap();
    assert_eq!(first.id.as_str(), "logsvc");
    assert_eq!(first.line, "hello-log");

    drop(app);
    let _ = std::fs::remove_dir_all(log_dir);
}

#[test]
fn metrics_command_is_invocable_through_ipc_when_allowed() {
    let mut context = tauri::test::mock_context(tauri::test::noop_assets());
    context.runtime_authority_mut().__allow_command(
        "plugin:background|metrics".into(),
        tauri::utils::acl::ExecutionContext::Local,
    );

    let app = tauri::test::mock_builder()
        .plugin(
            BackgroundBuilder::<tauri::test::MockRuntime>::new()
                .register_factory(|_app| Arc::new(LoggingFactory))
                .register_service(|_app| {
                    LoggingFactory
                        .create(ServiceId::new("logsvc"), serde_json::json!({}))
                        .unwrap()
                })
                .build(),
        )
        .build(context)
        .unwrap();

    let background = app.state::<Background<tauri::test::MockRuntime>>();
    tauri::async_runtime::block_on(background.start("logsvc")).unwrap();

    let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
        .build()
        .unwrap();
    let url = if cfg!(any(windows, target_os = "android")) {
        "http://tauri.localhost"
    } else {
        "tauri://localhost"
    };

    let response = tauri::test::get_ipc_response(
        &webview,
        tauri::webview::InvokeRequest {
            cmd: "plugin:background|metrics".into(),
            callback: tauri::ipc::CallbackFn(0),
            error: tauri::ipc::CallbackFn(1),
            url: url.parse().unwrap(),
            body: tauri::ipc::InvokeBody::Json(serde_json::json!({ "id": "logsvc" })),
            headers: Default::default(),
            invoke_key: tauri::test::INVOKE_KEY.to_string(),
        },
    )
    .unwrap();

    let metrics: tauri_plugin_background::ServiceMetrics = response.deserialize().unwrap();
    assert_eq!(metrics.id.as_str(), "logsvc");
    assert_eq!(metrics.phase, ServicePhase::Running);
    assert_eq!(metrics.restart_count, 0);
}

#[test]
fn plugin_records_audit_history_end_to_end() {
    let app = logging_app();
    let background = app.state::<Background<tauri::test::MockRuntime>>();
    tauri::async_runtime::block_on(background.start("logsvc")).unwrap();

    let entries = tauri::async_runtime::block_on(background.history("logsvc", None)).unwrap();
    assert!(!entries.is_empty());
    assert!(entries.iter().any(|entry| matches!(
        entry.kind,
        tauri_plugin_background::ServiceAuditKind::Status {
            phase: ServicePhase::Running,
            ..
        }
    )));

    tauri::async_runtime::block_on(background.clear_history("logsvc")).unwrap();
    assert!(
        tauri::async_runtime::block_on(background.history("logsvc", None))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn history_commands_are_invocable_through_ipc_when_allowed() {
    let mut context = tauri::test::mock_context(tauri::test::noop_assets());
    for command in ["history", "clear_history"] {
        context.runtime_authority_mut().__allow_command(
            format!("plugin:background|{command}"),
            tauri::utils::acl::ExecutionContext::Local,
        );
    }

    let app = tauri::test::mock_builder()
        .plugin(
            BackgroundBuilder::<tauri::test::MockRuntime>::new()
                .register_factory(|_app| Arc::new(LoggingFactory))
                .register_service(|_app| {
                    LoggingFactory
                        .create(ServiceId::new("logsvc"), serde_json::json!({}))
                        .unwrap()
                })
                .build(),
        )
        .build(context)
        .unwrap();

    let background = app.state::<Background<tauri::test::MockRuntime>>();
    tauri::async_runtime::block_on(background.start("logsvc")).unwrap();

    let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
        .build()
        .unwrap();
    let url = if cfg!(any(windows, target_os = "android")) {
        "http://tauri.localhost"
    } else {
        "tauri://localhost"
    };

    let response = tauri::test::get_ipc_response(
        &webview,
        tauri::webview::InvokeRequest {
            cmd: "plugin:background|history".into(),
            callback: tauri::ipc::CallbackFn(0),
            error: tauri::ipc::CallbackFn(1),
            url: url.parse().unwrap(),
            body: tauri::ipc::InvokeBody::Json(serde_json::json!({
                "id": "logsvc",
                "limit": 10
            })),
            headers: Default::default(),
            invoke_key: tauri::test::INVOKE_KEY.to_string(),
        },
    )
    .unwrap();

    let entries: Vec<tauri_plugin_background::ServiceAuditEntry> = response.deserialize().unwrap();
    assert!(!entries.is_empty());

    tauri::test::get_ipc_response(
        &webview,
        tauri::webview::InvokeRequest {
            cmd: "plugin:background|clear_history".into(),
            callback: tauri::ipc::CallbackFn(0),
            error: tauri::ipc::CallbackFn(1),
            url: url.parse().unwrap(),
            body: tauri::ipc::InvokeBody::Json(serde_json::json!({ "id": "logsvc" })),
            headers: Default::default(),
            invoke_key: tauri::test::INVOKE_KEY.to_string(),
        },
    )
    .unwrap();

    assert!(
        tauri::async_runtime::block_on(background.history("logsvc", None))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn logs_commands_are_invocable_through_ipc_when_allowed() {
    let mut context = tauri::test::mock_context(tauri::test::noop_assets());
    for command in ["logs", "clear_logs"] {
        context.runtime_authority_mut().__allow_command(
            format!("plugin:background|{command}"),
            tauri::utils::acl::ExecutionContext::Local,
        );
    }

    let app = tauri::test::mock_builder()
        .plugin(
            BackgroundBuilder::<tauri::test::MockRuntime>::new()
                .register_factory(|_app| Arc::new(LoggingFactory))
                .register_service(|_app| {
                    LoggingFactory
                        .create(ServiceId::new("logsvc"), serde_json::json!({}))
                        .unwrap()
                })
                .build(),
        )
        .build(context)
        .unwrap();

    let background = app.state::<Background<tauri::test::MockRuntime>>();
    tauri::async_runtime::block_on(background.start("logsvc")).unwrap();

    let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
        .build()
        .unwrap();
    let url = if cfg!(any(windows, target_os = "android")) {
        "http://tauri.localhost"
    } else {
        "tauri://localhost"
    };

    let response = tauri::test::get_ipc_response(
        &webview,
        tauri::webview::InvokeRequest {
            cmd: "plugin:background|logs".into(),
            callback: tauri::ipc::CallbackFn(0),
            error: tauri::ipc::CallbackFn(1),
            url: url.parse().unwrap(),
            body: tauri::ipc::InvokeBody::Json(serde_json::json!({
                "id": "logsvc",
                "limit": 10
            })),
            headers: Default::default(),
            invoke_key: tauri::test::INVOKE_KEY.to_string(),
        },
    )
    .unwrap();

    let logs: Vec<tauri_plugin_background::ServiceLog> = response.deserialize().unwrap();
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].line, "hello-log");

    tauri::test::get_ipc_response(
        &webview,
        tauri::webview::InvokeRequest {
            cmd: "plugin:background|clear_logs".into(),
            callback: tauri::ipc::CallbackFn(0),
            error: tauri::ipc::CallbackFn(1),
            url: url.parse().unwrap(),
            body: tauri::ipc::InvokeBody::Json(serde_json::json!({ "id": "logsvc" })),
            headers: Default::default(),
            invoke_key: tauri::test::INVOKE_KEY.to_string(),
        },
    )
    .unwrap();

    assert!(
        tauri::async_runtime::block_on(background.logs("logsvc", None))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn default_permissions_are_least_privilege() {
    let default = include_str!("../permissions/default.toml");

    for permission in [
        "allow-list",
        "allow-status",
        "allow-start",
        "allow-stop",
        "allow-restart",
    ] {
        assert!(default.contains(permission), "missing {permission}");
    }

    for permission in [
        "allow-kill",
        "allow-stop-all",
        "allow-create",
        "allow-remove",
    ] {
        assert!(!default.contains(permission), "unexpected {permission}");
    }
}

#[test]
fn plugin_setup_uses_default_config_and_manages_a_service() {
    let app = tauri::test::mock_builder()
        .plugin(
            BackgroundBuilder::<tauri::test::MockRuntime>::new()
                .register_factory(|_app| Arc::new(TestFactory))
                .register_service(|_app| {
                    TestFactory
                        .create(ServiceId::new("svc"), serde_json::json!({}))
                        .unwrap()
                })
                .build(),
        )
        .build(tauri::test::mock_context(tauri::test::noop_assets()))
        .unwrap();

    let background = app.state::<Background<tauri::test::MockRuntime>>();

    let started = tauri::async_runtime::block_on(background.start("svc")).unwrap();
    assert_eq!(started.outcome, StartOutcome::Started);
    assert_eq!(started.snapshot.phase, ServicePhase::Running);

    let status = tauri::async_runtime::block_on(background.status("svc")).unwrap();
    assert_eq!(status.phase, ServicePhase::Running);

    let stopped = tauri::async_runtime::block_on(background.stop("svc")).unwrap();
    assert_eq!(stopped.outcome, StopOutcome::Stopped);
    assert_eq!(stopped.snapshot.phase, ServicePhase::Stopped);
}

#[test]
fn reload_config_command_replaces_the_full_service_config() {
    let mut context = tauri::test::mock_context(tauri::test::noop_assets());
    context.runtime_authority_mut().__allow_command(
        "plugin:background|reload_config".into(),
        tauri::utils::acl::ExecutionContext::Local,
    );

    let app = tauri::test::mock_builder()
        .plugin(
            BackgroundBuilder::<tauri::test::MockRuntime>::new()
                .register_factory(|_app| Arc::new(TestFactory))
                .register_service(|_app| {
                    TestFactory
                        .create(ServiceId::new("svc"), serde_json::json!({}))
                        .unwrap()
                })
                .build(),
        )
        .build(context)
        .unwrap();

    let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
        .build()
        .unwrap();
    let url = if cfg!(any(windows, target_os = "android")) {
        "http://tauri.localhost"
    } else {
        "tauri://localhost"
    };

    let response = tauri::test::get_ipc_response(
        &webview,
        tauri::webview::InvokeRequest {
            cmd: "plugin:background|reload_config".into(),
            callback: tauri::ipc::CallbackFn(0),
            error: tauri::ipc::CallbackFn(1),
            url: url.parse().unwrap(),
            body: tauri::ipc::InvokeBody::Json(serde_json::json!({
                "service": {
                    "id": "svc",
                    "kind": "test",
                    "name": "Reloaded",
                    "description": "new description",
                    "autoStart": false,
                    "config": {},
                    "restart": { "policy": "never" }
                }
            })),
            headers: Default::default(),
            invoke_key: tauri::test::INVOKE_KEY.to_string(),
        },
    )
    .unwrap();

    let snapshot: ServiceSnapshot = response.deserialize().unwrap();
    assert_eq!(snapshot.meta.id.as_str(), "svc");
    assert_eq!(snapshot.meta.name, "Reloaded");
    assert_eq!(
        snapshot.meta.description.as_deref(),
        Some("new description")
    );
    assert_eq!(snapshot.phase, ServicePhase::Stopped);
}

#[test]
fn reload_is_not_in_default_permissions() {
    let default = include_str!("../permissions/default.toml");
    assert!(!default.contains("allow-reload"));
}

#[test]
fn reload_command_is_invocable_through_ipc_when_allowed() {
    let mut context = tauri::test::mock_context(tauri::test::noop_assets());
    context.runtime_authority_mut().__allow_command(
        "plugin:background|reload".into(),
        tauri::utils::acl::ExecutionContext::Local,
    );

    let app = tauri::test::mock_builder()
        .plugin(
            BackgroundBuilder::<tauri::test::MockRuntime>::new()
                .register_factory(|_app| Arc::new(TestFactory))
                .register_service(|_app| {
                    TestFactory
                        .create(ServiceId::new("svc"), serde_json::json!({}))
                        .unwrap()
                })
                .build(),
        )
        .build(context)
        .unwrap();

    let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
        .build()
        .unwrap();

    let url = if cfg!(any(windows, target_os = "android")) {
        "http://tauri.localhost"
    } else {
        "tauri://localhost"
    };

    let response = tauri::test::get_ipc_response(
        &webview,
        tauri::webview::InvokeRequest {
            cmd: "plugin:background|reload".into(),
            callback: tauri::ipc::CallbackFn(0),
            error: tauri::ipc::CallbackFn(1),
            url: url.parse().unwrap(),
            body: tauri::ipc::InvokeBody::Json(serde_json::json!({
                "id": "svc",
                "kind": "test",
                "config": {}
            })),
            headers: Default::default(),
            invoke_key: tauri::test::INVOKE_KEY.to_string(),
        },
    )
    .unwrap();

    let snapshot: ServiceSnapshot = response.deserialize().unwrap();
    assert_eq!(snapshot.meta.id.as_str(), "svc");
    assert_eq!(snapshot.phase, ServicePhase::Stopped);
}

#[test]
fn plugin_command_is_invocable_through_ipc_and_permissions_are_enforced() {
    let mut context = tauri::test::mock_context(tauri::test::noop_assets());
    context.runtime_authority_mut().__allow_command(
        "plugin:background|status".into(),
        tauri::utils::acl::ExecutionContext::Local,
    );

    let app = tauri::test::mock_builder()
        .plugin(
            BackgroundBuilder::<tauri::test::MockRuntime>::new()
                .register_service(|_app| {
                    TestFactory
                        .create(ServiceId::new("svc"), serde_json::json!({}))
                        .unwrap()
                })
                .build(),
        )
        .build(context)
        .unwrap();

    let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
        .build()
        .unwrap();

    let url = if cfg!(any(windows, target_os = "android")) {
        "http://tauri.localhost"
    } else {
        "tauri://localhost"
    };

    let status = tauri::test::get_ipc_response(
        &webview,
        tauri::webview::InvokeRequest {
            cmd: "plugin:background|status".into(),
            callback: tauri::ipc::CallbackFn(0),
            error: tauri::ipc::CallbackFn(1),
            url: url.parse().unwrap(),
            body: tauri::ipc::InvokeBody::Json(serde_json::json!({ "id": "svc" })),
            headers: Default::default(),
            invoke_key: tauri::test::INVOKE_KEY.to_string(),
        },
    )
    .unwrap();

    let snapshot: ServiceSnapshot = status.deserialize().unwrap();
    assert_eq!(snapshot.meta.id.as_str(), "svc");
    assert_eq!(snapshot.phase, ServicePhase::Stopped);

    let denied = tauri::test::get_ipc_response(
        &webview,
        tauri::webview::InvokeRequest {
            cmd: "plugin:background|start".into(),
            callback: tauri::ipc::CallbackFn(0),
            error: tauri::ipc::CallbackFn(1),
            url: url.parse().unwrap(),
            body: tauri::ipc::InvokeBody::Json(serde_json::json!({ "id": "svc" })),
            headers: Default::default(),
            invoke_key: tauri::test::INVOKE_KEY.to_string(),
        },
    )
    .unwrap_err();

    assert!(
        denied.to_string().contains("background.start not allowed"),
        "{denied}"
    );
}
