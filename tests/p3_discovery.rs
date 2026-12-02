use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tauri::Manager;
use tauri_plugin_background::{
    Background, BackgroundBuilder, BackgroundError, EventSink, HealthStatus, ManagerConfig,
    RunningService, Service, ServiceConfig, ServiceContext, ServiceEvent, ServiceFileConfig,
    ServiceId, ServiceManager, ServiceMeta, ServicePhase, ServiceSpec, ShareConfig, SharedRegistry,
    SharedServiceEndpoint, StopMode, read_shared_registry, resolve_shared_service,
};

fn temp_path(name: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "tauri-plugin-background-registry-{}-{name}-{nonce}.json",
        std::process::id()
    ))
}

fn endpoint(name: &str, endpoint: &str) -> SharedServiceEndpoint {
    SharedServiceEndpoint {
        service_id: ServiceId::new("yolo-service"),
        name: name.into(),
        protocol: "http".into(),
        endpoint: endpoint.into(),
        metadata: Some(serde_json::json!({ "model": "yolo11" })),
        pid: Some(4242),
        phase: ServicePhase::Running,
        health: HealthStatus::Healthy,
        updated_at: 1,
    }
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
fn registry_writes_reads_and_clears_on_owner_exit() {
    let path = temp_path("roundtrip");
    let registry = SharedRegistry::new(&path, Duration::from_millis(20)).unwrap();
    registry.upsert(endpoint("yolo", "http://127.0.0.1:9527"));

    wait_until(|| {
        read_shared_registry(&path)
            .map(|snapshot| snapshot.services.contains_key("yolo"))
            .unwrap_or(false)
    });

    let snapshot = read_shared_registry(&path).unwrap();
    assert_eq!(snapshot.owner_pid, std::process::id());
    assert_eq!(snapshot.services["yolo"].endpoint, "http://127.0.0.1:9527");
    assert_eq!(snapshot.services["yolo"].pid, Some(4242));
    assert_eq!(
        resolve_shared_service(&path, "yolo")
            .unwrap()
            .unwrap()
            .service_id
            .as_str(),
        "yolo-service"
    );
    assert!(resolve_shared_service(&path, "missing").unwrap().is_none());

    drop(registry);
    wait_until(|| {
        read_shared_registry(&path)
            .map(|snapshot| snapshot.services.is_empty())
            .unwrap_or(false)
    });
    let _ = std::fs::remove_file(path);
}

#[test]
fn registry_snapshot_detects_stale_heartbeats() {
    let snapshot = tauri_plugin_background::SharedRegistrySnapshot {
        version: 1,
        owner_pid: 1,
        updated_at: 1_000,
        services: Default::default(),
    };
    assert!(!snapshot.is_stale(1_500, 1_000));
    assert!(snapshot.is_stale(2_500, 1_000));
}

#[test]
fn share_config_defaults_alias_to_service_id_and_parses_from_service_config() {
    let service: ServiceConfig = serde_json::from_value(serde_json::json!({
        "id": "yolo-service",
        "kind": "process",
        "config": {},
        "share": {
            "protocol": "http",
            "endpoint": "http://127.0.0.1:9527",
            "metadata": { "model": "yolo11" }
        }
    }))
    .unwrap();
    let share = service.share.as_ref().unwrap();
    assert_eq!(share.alias(&service.id), "yolo-service");
    assert_eq!(share.protocol, "http");
    assert_eq!(
        share.metadata.as_ref().unwrap()["model"],
        serde_json::json!("yolo11")
    );

    let named: ShareConfig = serde_json::from_value(serde_json::json!({
        "name": "yolo",
        "protocol": "grpc",
        "endpoint": "http://127.0.0.1:50051"
    }))
    .unwrap();
    assert_eq!(named.alias(&ServiceId::new("service")), "yolo");
}

#[test]
fn service_file_config_rejects_duplicate_share_aliases() {
    let file: ServiceFileConfig = serde_json::from_value(serde_json::json!({
        "services": [
            {
                "id": "one",
                "kind": "test",
                "share": { "name": "shared", "protocol": "http", "endpoint": "http://a" }
            },
            {
                "id": "two",
                "kind": "test",
                "share": { "name": "shared", "protocol": "http", "endpoint": "http://b" }
            }
        ]
    }))
    .unwrap();
    assert_eq!(
        file.validate().unwrap_err().code,
        tauri_plugin_background::ErrorCode::InvalidConfig
    );
}

#[test]
fn shared_endpoint_serializes_in_camel_case() {
    let value = serde_json::to_value(endpoint("yolo", "http://127.0.0.1:9527")).unwrap();
    assert_eq!(value["serviceId"], "yolo-service");
    assert_eq!(value["updatedAt"], 1);
    assert_eq!(value["protocol"], "http");
}

struct TestRunning;

#[async_trait]
impl RunningService for TestRunning {
    async fn stop(&mut self, _mode: StopMode) -> Result<(), BackgroundError> {
        Ok(())
    }
}

struct SharingService {
    meta: ServiceMeta,
}

#[async_trait]
impl Service for SharingService {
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

fn sharing_spec_for(id: &str, alias: &str) -> ServiceSpec {
    ServiceSpec::new(Arc::new(SharingService {
        meta: ServiceMeta {
            id: ServiceId::new(id),
            name: "YOLO".into(),
            kind: "task".into(),
            description: None,
            tags: vec![],
        },
    }))
    .with_share(ShareConfig {
        name: Some(alias.into()),
        protocol: "http".into(),
        endpoint: "http://127.0.0.1:9527".into(),
        metadata: Some(serde_json::json!({ "model": "yolo11" })),
    })
}

fn sharing_spec() -> ServiceSpec {
    sharing_spec_for("yolo-service", "yolo")
}

#[test]
fn registry_replaces_aliases_for_the_same_service_and_removes_service_entries() {
    let path = temp_path("alias");
    let registry = SharedRegistry::new(&path, Duration::from_millis(20)).unwrap();
    registry.upsert(endpoint("yolo", "http://127.0.0.1:9527"));
    registry.upsert(endpoint("yolo-v2", "http://127.0.0.1:9528"));

    wait_until(|| {
        read_shared_registry(&path)
            .map(|snapshot| {
                snapshot.services.contains_key("yolo-v2") && !snapshot.services.contains_key("yolo")
            })
            .unwrap_or(false)
    });

    registry.remove_service(&ServiceId::new("yolo-service"));
    wait_until(|| {
        read_shared_registry(&path)
            .map(|snapshot| snapshot.services.is_empty())
            .unwrap_or(false)
    });
    drop(registry);
    let _ = std::fs::remove_file(path);
}

#[tokio::test]
async fn manager_shutdown_clears_the_shared_registry() {
    let path = temp_path("shutdown");
    let registry = Arc::new(SharedRegistry::new(&path, Duration::from_millis(20)).unwrap());
    let manager = ServiceManager::new(Arc::new(NoopDiscoverySink), ManagerConfig::default());
    manager.set_shared_registry(registry).await;
    manager.register(sharing_spec()).await.unwrap();
    manager.start("yolo-service").await.unwrap();
    wait_until(|| {
        read_shared_registry(&path)
            .map(|snapshot| snapshot.services.contains_key("yolo"))
            .unwrap_or(false)
    });

    manager.shutdown().await;
    wait_until(|| {
        read_shared_registry(&path)
            .map(|snapshot| snapshot.services.is_empty())
            .unwrap_or(false)
    });
}

#[tokio::test]
async fn manager_rejects_shares_without_a_registry() {
    let manager = ServiceManager::new(Arc::new(NoopDiscoverySink), ManagerConfig::default());
    let error = manager.register(sharing_spec()).await.unwrap_err();
    assert_eq!(
        error.code,
        tauri_plugin_background::ErrorCode::InvalidConfig
    );
}

#[tokio::test]
async fn manager_rejects_duplicate_shared_aliases() {
    let path = temp_path("alias-manager");
    let registry = Arc::new(SharedRegistry::new(&path, Duration::from_millis(20)).unwrap());
    let manager = ServiceManager::new(Arc::new(NoopDiscoverySink), ManagerConfig::default());
    manager.set_shared_registry(registry).await;
    manager
        .register(sharing_spec_for("one", "shared"))
        .await
        .unwrap();
    let error = manager
        .register(sharing_spec_for("two", "shared"))
        .await
        .unwrap_err();
    assert_eq!(
        error.code,
        tauri_plugin_background::ErrorCode::InvalidConfig
    );

    drop(manager);
    std::thread::sleep(Duration::from_millis(50));
    let _ = std::fs::remove_file(path);
}

struct NoopDiscoverySink;

impl EventSink for NoopDiscoverySink {
    fn emit(&self, _event: ServiceEvent) {}
}

#[cfg(feature = "process")]
#[derive(Default)]
struct RecordingSink {
    events: Mutex<Vec<ServiceEvent>>,
}

#[cfg(feature = "process")]
impl EventSink for RecordingSink {
    fn emit(&self, event: ServiceEvent) {
        self.events.lock().unwrap().push(event);
    }
}

#[cfg(feature = "process")]
#[tokio::test]
async fn process_children_inherit_the_shared_registry_path() {
    use tauri_plugin_background::{ProcessServiceBuilder, SHARED_REGISTRY_ENV};

    let path = temp_path("env");
    let registry = Arc::new(SharedRegistry::new(&path, Duration::from_millis(20)).unwrap());
    let sink = Arc::new(RecordingSink::default());
    let manager = ServiceManager::new(sink.clone(), ManagerConfig::default());
    manager.set_shared_registry(registry).await;

    let meta = ServiceMeta {
        id: ServiceId::new("yolo-service"),
        name: "YOLO".into(),
        kind: "process".into(),
        description: None,
        tags: vec![],
    };
    let mut spec = ProcessServiceBuilder::new(meta, env!("CARGO_BIN_EXE_process-fixture"))
        .args(["--print-env", SHARED_REGISTRY_ENV])
        .build();
    spec.share = Some(ShareConfig {
        name: Some("yolo".into()),
        protocol: "http".into(),
        endpoint: "http://127.0.0.1:9527".into(),
        metadata: None,
    });
    manager.register(spec).await.unwrap();
    manager.start("yolo-service").await.unwrap();

    let expected = format!("env={}", path.display());
    let mut found = false;
    for _ in 0..100 {
        let events = sink.events.lock().unwrap().clone();
        if events.iter().any(|event| {
            matches!(
                event,
                ServiceEvent::Log { line, .. } if line == &expected
            )
        }) {
            found = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(found, "child did not inherit {SHARED_REGISTRY_ENV}");

    wait_until(|| {
        read_shared_registry(&path)
            .map(|snapshot| snapshot.services.contains_key("yolo"))
            .unwrap_or(false)
    });

    manager.kill("yolo-service").await.unwrap();
    let _ = std::fs::remove_file(path);
}

#[test]
fn default_permissions_include_shared_discovery_reads() {
    let default = include_str!("../permissions/default.toml");
    assert!(default.contains("allow-shared-services"));
    assert!(default.contains("allow-shared-service"));
}

#[test]
fn shared_discovery_commands_are_invocable_through_ipc() {
    let path = temp_path("ipc");
    let mut context = tauri::test::mock_context(tauri::test::noop_assets());
    context.config_mut().plugins.0.insert(
        "background".into(),
        serde_json::json!({
            "sharedRegistryPath": path.to_string_lossy(),
            "sharedRegistryHeartbeatMs": 20
        }),
    );
    for command in ["shared_services", "shared_service"] {
        context.runtime_authority_mut().__allow_command(
            format!("plugin:background|{command}"),
            tauri::utils::acl::ExecutionContext::Local,
        );
    }

    let app = tauri::test::mock_builder()
        .plugin(
            BackgroundBuilder::<tauri::test::MockRuntime>::new()
                .register_service(|_app| sharing_spec())
                .build(),
        )
        .build(context)
        .unwrap();
    let background = app.state::<Background<tauri::test::MockRuntime>>();
    tauri::async_runtime::block_on(background.start("yolo-service")).unwrap();

    let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
        .build()
        .unwrap();
    let url = if cfg!(any(windows, target_os = "android")) {
        "http://tauri.localhost"
    } else {
        "tauri://localhost"
    };

    let list = tauri::test::get_ipc_response(
        &webview,
        tauri::webview::InvokeRequest {
            cmd: "plugin:background|shared_services".into(),
            callback: tauri::ipc::CallbackFn(0),
            error: tauri::ipc::CallbackFn(1),
            url: url.parse().unwrap(),
            body: tauri::ipc::InvokeBody::Json(serde_json::json!({})),
            headers: Default::default(),
            invoke_key: tauri::test::INVOKE_KEY.to_string(),
        },
    )
    .unwrap();
    let endpoints: Vec<SharedServiceEndpoint> = list.deserialize().unwrap();
    assert_eq!(endpoints.len(), 1);
    assert_eq!(endpoints[0].name, "yolo");

    let resolved = tauri::test::get_ipc_response(
        &webview,
        tauri::webview::InvokeRequest {
            cmd: "plugin:background|shared_service".into(),
            callback: tauri::ipc::CallbackFn(0),
            error: tauri::ipc::CallbackFn(1),
            url: url.parse().unwrap(),
            body: tauri::ipc::InvokeBody::Json(serde_json::json!({ "name": "yolo" })),
            headers: Default::default(),
            invoke_key: tauri::test::INVOKE_KEY.to_string(),
        },
    )
    .unwrap();
    let endpoint: Option<SharedServiceEndpoint> = resolved.deserialize().unwrap();
    assert_eq!(endpoint.unwrap().endpoint, "http://127.0.0.1:9527");

    tauri::async_runtime::block_on(background.stop("yolo-service")).unwrap();
    drop(app);
    std::thread::sleep(Duration::from_millis(50));
    let _ = std::fs::remove_file(path);
}

#[test]
fn plugin_publishes_shared_service_endpoint_and_phase() {
    let path = temp_path("plugin");
    let mut context = tauri::test::mock_context(tauri::test::noop_assets());
    context.config_mut().plugins.0.insert(
        "background".into(),
        serde_json::json!({
            "sharedRegistryPath": path.to_string_lossy(),
            "sharedRegistryHeartbeatMs": 20
        }),
    );

    let app = tauri::test::mock_builder()
        .plugin(
            BackgroundBuilder::<tauri::test::MockRuntime>::new()
                .register_service(|_app| sharing_spec())
                .build(),
        )
        .build(context)
        .unwrap();
    let background = app.state::<Background<tauri::test::MockRuntime>>();
    tauri::async_runtime::block_on(background.start("yolo-service")).unwrap();

    wait_until(|| {
        read_shared_registry(&path)
            .map(|snapshot| {
                snapshot
                    .services
                    .get("yolo")
                    .is_some_and(|endpoint| endpoint.phase == ServicePhase::Running)
            })
            .unwrap_or(false)
    });

    let snapshot = read_shared_registry(&path).unwrap();
    let yolo = &snapshot.services["yolo"];
    assert_eq!(yolo.endpoint, "http://127.0.0.1:9527");
    assert_eq!(yolo.health, HealthStatus::Healthy);
    assert_eq!(yolo.metadata.as_ref().unwrap()["model"], "yolo11");

    let shared = tauri::async_runtime::block_on(background.shared_services());
    assert_eq!(shared.len(), 1);
    assert_eq!(shared[0].name, "yolo");
    assert_eq!(
        tauri::async_runtime::block_on(background.resolve_shared_service("yolo"))
            .unwrap()
            .endpoint,
        "http://127.0.0.1:9527"
    );

    tauri::async_runtime::block_on(background.stop("yolo-service")).unwrap();
    wait_until(|| {
        read_shared_registry(&path)
            .map(|snapshot| {
                snapshot
                    .services
                    .get("yolo")
                    .is_some_and(|endpoint| endpoint.phase == ServicePhase::Stopped)
            })
            .unwrap_or(false)
    });

    drop(app);
    std::thread::sleep(Duration::from_millis(50));
    let _ = std::fs::remove_file(path);
}
