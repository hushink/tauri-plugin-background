use std::sync::Arc;

use async_trait::async_trait;
use tauri::Manager;
use tauri_plugin_background::{
    Background, BackgroundBuilder, BackgroundError, ErrorCode, EventSink, ManagerConfig,
    RunningService, ServiceBuilder, ServiceContext, ServiceEvent, ServiceKey, ServiceManager,
    ServiceMeta, ServicePhase, ServiceSpec, StopMode, TypedService, TypedServiceLookupError,
    TypedServiceRegistry,
};

#[derive(Debug, PartialEq)]
struct Client {
    value: u32,
}

#[derive(Debug, PartialEq)]
struct Other(u32);

static CLIENT: ServiceKey<Client> = ServiceKey::new("typed");
static SECOND_CLIENT: ServiceKey<Client> = ServiceKey::new("typed-2");
static SAME_ID_OTHER_TYPE: ServiceKey<Other> = ServiceKey::new("typed");
static WRONG_ID: ServiceKey<Client> = ServiceKey::new("other");

struct NoopSink;

impl EventSink for NoopSink {
    fn emit(&self, _event: ServiceEvent) {}
}

struct TestRunning;

#[async_trait]
impl RunningService for TestRunning {
    async fn stop(&mut self, _mode: StopMode) -> Result<(), BackgroundError> {
        Ok(())
    }
}

fn typed_spec(id: &str, fail: bool) -> ServiceSpec {
    let meta = ServiceMeta {
        id: id.into(),
        name: id.into(),
        kind: "typed".into(),
        description: None,
        tags: vec![],
    };
    ServiceBuilder::new(meta)
        .start(move |ctx: ServiceContext| async move {
            ctx.provide(&CLIENT, Arc::new(Client { value: 42 }))?;
            if fail {
                return Err(BackgroundError::new(
                    ErrorCode::StartFailed,
                    "intentional failure",
                ));
            }
            Ok(Box::new(TestRunning) as Box<dyn RunningService>)
        })
        .build()
        .unwrap()
}

#[test]
fn registry_binds_id_and_type_and_invalidates_stale_generations() {
    let registry = TypedServiceRegistry::default();
    let id = tauri_plugin_background::ServiceId::new("typed");
    let generation = registry.begin_generation(&id);

    assert!(registry.provide(&CLIENT, generation, Arc::new(Client { value: 7 })));
    assert_eq!(registry.get(&CLIENT).unwrap().value, 7);
    assert!(registry.get_ready(&CLIENT).is_none());
    assert_eq!(
        registry.unique_ready::<Client>().unwrap_err(),
        TypedServiceLookupError::NotFound
    );

    registry.mark_ready(&id, true);
    assert_eq!(registry.get_ready(&CLIENT).unwrap().value, 7);
    assert_eq!(registry.unique_ready::<Client>().unwrap().value, 7);
    assert!(registry.get(&SAME_ID_OTHER_TYPE).is_none());
    assert!(registry.get(&WRONG_ID).is_none());

    registry.remove_service(&id);
    assert!(registry.get(&CLIENT).is_none());
    assert!(!registry.provide(&CLIENT, generation, Arc::new(Client { value: 8 })));
    assert!(registry.get(&CLIENT).is_none());
}

#[test]
fn unique_ready_rejects_multiple_services_of_the_same_type() {
    let registry = TypedServiceRegistry::default();
    let first = tauri_plugin_background::ServiceId::new("typed");
    let second = tauri_plugin_background::ServiceId::new("typed-2");
    let first_generation = registry.begin_generation(&first);
    let second_generation = registry.begin_generation(&second);
    assert!(registry.provide(&CLIENT, first_generation, Arc::new(Client { value: 1 })));
    assert!(registry.provide(
        &SECOND_CLIENT,
        second_generation,
        Arc::new(Client { value: 2 })
    ));
    registry.mark_ready(&first, true);
    registry.mark_ready(&second, true);

    assert_eq!(
        registry.unique_ready::<Client>().unwrap_err(),
        TypedServiceLookupError::Ambiguous(2)
    );
    assert_eq!(registry.get_ready(&CLIENT).unwrap().value, 1);
    assert_eq!(registry.get_ready(&SECOND_CLIENT).unwrap().value, 2);
}

#[tokio::test]
async fn services_can_publish_a_typed_value_without_a_static_key() {
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    let meta = ServiceMeta {
        id: "typed".into(),
        name: "typed".into(),
        kind: "typed".into(),
        description: None,
        tags: vec![],
    };
    let spec = ServiceBuilder::new(meta)
        .start(|ctx: ServiceContext| async move {
            ctx.provide_service(Arc::new(Client { value: 9 }))?;
            Ok(Box::new(TestRunning) as Box<dyn RunningService>)
        })
        .build()
        .unwrap();
    manager.register(spec).await.unwrap();

    manager.start("typed").await.unwrap();
    let id = tauri_plugin_background::ServiceId::new("typed");
    assert_eq!(
        manager
            .typed_registry()
            .get_ready_by_id::<Client>(&id)
            .expect("dynamically published value")
            .value,
        9
    );
    assert_eq!(
        manager
            .typed_service(&CLIENT)
            .expect("static key lookup")
            .value,
        9
    );

    manager.stop("typed").await.unwrap();
    assert!(
        manager
            .typed_registry()
            .get_ready_by_id::<Client>(&id)
            .is_none()
    );
}

#[tokio::test]
async fn typing_is_scoped_to_the_running_service_lifecycle() {
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    manager.register(typed_spec("typed", false)).await.unwrap();

    manager.start("typed").await.unwrap();
    assert_eq!(
        manager.typed_service(&CLIENT).expect("typed value").value,
        42
    );

    manager.stop("typed").await.unwrap();
    assert!(manager.typed_service(&CLIENT).is_none());

    manager.start("typed").await.unwrap();
    assert_eq!(
        manager.typed_service(&CLIENT).expect("typed value").value,
        42
    );
}

#[tokio::test]
async fn failed_start_removes_published_values() {
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    manager.register(typed_spec("typed", true)).await.unwrap();

    let error = manager.start("typed").await.unwrap_err();
    assert_eq!(error.code, ErrorCode::StartFailed);
    assert!(manager.typed_service(&CLIENT).is_none());
    assert_eq!(
        manager.status("typed").await.unwrap().phase,
        ServicePhase::Failed
    );
}

#[tokio::test]
async fn provide_rejects_a_key_for_a_different_service_id() {
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    let meta = ServiceMeta {
        id: "typed".into(),
        name: "typed".into(),
        kind: "typed".into(),
        description: None,
        tags: vec![],
    };
    let spec = ServiceBuilder::new(meta)
        .start(|ctx: ServiceContext| async move {
            ctx.provide(&WRONG_ID, Arc::new(Client { value: 1 }))?;
            Ok(Box::new(TestRunning) as Box<dyn RunningService>)
        })
        .build()
        .unwrap();
    manager.register(spec).await.unwrap();

    let error = manager.start("typed").await.unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidConfig);
    assert!(manager.typed_service(&CLIENT).is_none());
}

#[tauri::command]
async fn read_typed_client(
    background: tauri::State<'_, Background<tauri::test::MockRuntime>>,
) -> Result<u32, String> {
    let client = background
        .typed_service(&CLIENT)
        .await
        .map_err(|error| error.to_string())?;
    Ok(client.value)
}

#[tauri::command]
async fn read_typed_extractor(service: TypedService<Client>) -> Result<u32, String> {
    Ok(service.as_ref().value)
}

#[tauri::command]
async fn read_typed_by_id(
    background: tauri::State<'_, Background<tauri::test::MockRuntime>>,
    id: String,
) -> Result<u32, String> {
    let client = background
        .typed_service_by_id::<Client>(&id)
        .await
        .map_err(|error| error.to_string())?;
    Ok(client.value)
}

#[test]
fn tauri_commands_can_resolve_a_typed_service() {
    let app = tauri::test::mock_builder()
        .invoke_handler(tauri::generate_handler![
            read_typed_client,
            read_typed_extractor,
            read_typed_by_id
        ])
        .plugin(
            BackgroundBuilder::<tauri::test::MockRuntime>::new()
                .register_service(|_app| typed_spec("typed", false))
                .build(),
        )
        .build(tauri::test::mock_context(tauri::test::noop_assets()))
        .unwrap();

    let background = app.state::<Background<tauri::test::MockRuntime>>();
    tauri::async_runtime::block_on(background.start("typed")).unwrap();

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
            cmd: "read_typed_client".into(),
            callback: tauri::ipc::CallbackFn(0),
            error: tauri::ipc::CallbackFn(1),
            url: url.parse().unwrap(),
            body: tauri::ipc::InvokeBody::Json(serde_json::json!({})),
            headers: Default::default(),
            invoke_key: tauri::test::INVOKE_KEY.to_string(),
        },
    )
    .unwrap();

    let value: u32 = response.deserialize().unwrap();
    assert_eq!(value, 42);

    let response = tauri::test::get_ipc_response(
        &webview,
        tauri::webview::InvokeRequest {
            cmd: "read_typed_extractor".into(),
            callback: tauri::ipc::CallbackFn(0),
            error: tauri::ipc::CallbackFn(1),
            url: url.parse().unwrap(),
            body: tauri::ipc::InvokeBody::Json(serde_json::json!({})),
            headers: Default::default(),
            invoke_key: tauri::test::INVOKE_KEY.to_string(),
        },
    )
    .unwrap();
    let value: u32 = response.deserialize().unwrap();
    assert_eq!(value, 42);

    let response = tauri::test::get_ipc_response(
        &webview,
        tauri::webview::InvokeRequest {
            cmd: "read_typed_by_id".into(),
            callback: tauri::ipc::CallbackFn(0),
            error: tauri::ipc::CallbackFn(1),
            url: url.parse().unwrap(),
            body: tauri::ipc::InvokeBody::Json(serde_json::json!({ "id": "typed" })),
            headers: Default::default(),
            invoke_key: tauri::test::INVOKE_KEY.to_string(),
        },
    )
    .unwrap();
    let value: u32 = response.deserialize().unwrap();
    assert_eq!(value, 42);
}
