use tauri::ipc::CommandScope;
use tauri::{AppHandle, Manager, Runtime, State};

use crate::core::config::ServiceConfig;
use crate::core::control::ServiceControlState;
use crate::core::discovery::SharedServiceEndpoint;
use crate::core::error::{BackgroundError, ErrorCode};
use crate::core::history::ServiceAuditEntry;
use crate::core::logs::ServiceLog;
use crate::core::manager::StopAllResult;
use crate::core::metrics::ServiceMetrics;
use crate::core::service::ServiceId;
use crate::core::state::{CommandResult, HealthStatus, ServiceSnapshot, StartOutcome, StopOutcome};
use crate::plugin::ext::Background;
use crate::plugin::scope::{ServiceScope, ensure_scope, scope_permits};

#[tauri::command]
pub(crate) async fn start<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
    id: String,
) -> Result<CommandResult<StartOutcome>, BackgroundError> {
    ensure_scope(&scope, &id)?;
    background.start(&id).await
}

#[tauri::command]
pub(crate) async fn stop<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
    id: String,
) -> Result<CommandResult<StopOutcome>, BackgroundError> {
    ensure_scope(&scope, &id)?;
    background.stop(&id).await
}

#[tauri::command]
pub(crate) async fn restart<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
    id: String,
) -> Result<CommandResult<StartOutcome>, BackgroundError> {
    ensure_scope(&scope, &id)?;
    background.restart(&id).await
}

#[tauri::command]
pub(crate) async fn kill<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
    id: String,
) -> Result<CommandResult<StopOutcome>, BackgroundError> {
    ensure_scope(&scope, &id)?;
    background.kill(&id).await
}

#[tauri::command]
pub(crate) async fn status<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
    id: String,
) -> Result<ServiceSnapshot, BackgroundError> {
    ensure_scope(&scope, &id)?;
    background.status(&id).await
}

#[tauri::command]
pub(crate) async fn readiness<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
    id: String,
) -> Result<HealthStatus, BackgroundError> {
    ensure_scope(&scope, &id)?;
    background.readiness(&id).await
}

#[tauri::command]
pub(crate) async fn list<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
) -> Result<Vec<ServiceSnapshot>, BackgroundError> {
    let mut services = background.list().await;
    services.retain(|snapshot| {
        scope_permits(scope.allows(), scope.denies(), snapshot.meta.id.as_str())
    });
    Ok(services)
}

#[tauri::command]
pub(crate) async fn stop_all<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
) -> Result<Vec<StopAllResult>, BackgroundError> {
    let ids: Vec<ServiceId> = background
        .list()
        .await
        .into_iter()
        .filter(|snapshot| scope_permits(scope.allows(), scope.denies(), snapshot.meta.id.as_str()))
        .map(|snapshot| snapshot.meta.id)
        .collect();
    Ok(background.stop_many(ids).await)
}

#[tauri::command]
pub(crate) async fn create<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
    id: String,
    kind: String,
    config: serde_json::Value,
) -> Result<ServiceSnapshot, BackgroundError> {
    ensure_scope(&scope, &id)?;
    background.create(ServiceId::new(id), &kind, config).await
}

#[tauri::command]
pub(crate) async fn remove<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
    id: String,
) -> Result<(), BackgroundError> {
    ensure_scope(&scope, &id)?;
    background.remove(&id).await
}

#[tauri::command]
pub(crate) async fn reload<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
    id: String,
    kind: String,
    config: serde_json::Value,
) -> Result<ServiceSnapshot, BackgroundError> {
    ensure_scope(&scope, &id)?;
    background
        .reload_from_factory(ServiceId::new(id), &kind, config)
        .await
}

#[tauri::command]
pub(crate) async fn metrics<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
    id: String,
) -> Result<ServiceMetrics, BackgroundError> {
    ensure_scope(&scope, &id)?;
    background.metrics(&id).await
}

#[tauri::command]
pub(crate) async fn reload_config<R: Runtime>(
    app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
    service: ServiceConfig,
) -> Result<ServiceSnapshot, BackgroundError> {
    ensure_scope(&scope, service.id.as_str())?;
    let factory = background
        .manager()
        .factory(&service.kind)
        .await
        .ok_or_else(|| {
            BackgroundError::new(
                ErrorCode::UnknownKind,
                format!("unknown kind '{}'", service.kind),
            )
            .with_service_id(service.id.clone())
        })?;
    let resource_dir = app.path().resource_dir().ok();
    let spec = service.build_spec(factory.as_ref(), resource_dir.as_deref())?;
    background.manager().reload(service.id.as_str(), spec).await
}

#[tauri::command]
pub(crate) async fn logs<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
    id: String,
    limit: Option<usize>,
    after: Option<u64>,
) -> Result<Vec<ServiceLog>, BackgroundError> {
    ensure_scope(&scope, &id)?;
    match after {
        Some(after) => background.logs_since(&id, after, limit).await,
        None => background.logs(&id, limit).await,
    }
}

#[tauri::command]
pub(crate) async fn clear_logs<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
    id: String,
) -> Result<(), BackgroundError> {
    ensure_scope(&scope, &id)?;
    background.clear_logs(&id).await
}

#[tauri::command]
pub(crate) async fn enable<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
    id: String,
) -> Result<ServiceControlState, BackgroundError> {
    ensure_scope(&scope, &id)?;
    background.enable(&id).await
}

#[tauri::command]
pub(crate) async fn disable<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
    id: String,
) -> Result<ServiceControlState, BackgroundError> {
    ensure_scope(&scope, &id)?;
    background.disable(&id).await
}

#[tauri::command]
pub(crate) async fn state<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
    id: String,
) -> Result<ServiceControlState, BackgroundError> {
    ensure_scope(&scope, &id)?;
    background.state(&id).await
}

#[tauri::command]
pub(crate) async fn states<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
) -> Result<Vec<ServiceControlState>, BackgroundError> {
    let mut states = background.states().await;
    states.retain(|state| scope_permits(scope.allows(), scope.denies(), state.id.as_str()));
    Ok(states)
}

#[tauri::command]
pub(crate) async fn history<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
    id: String,
    limit: Option<usize>,
) -> Result<Vec<ServiceAuditEntry>, BackgroundError> {
    ensure_scope(&scope, &id)?;
    background.history(&id, limit).await
}

#[tauri::command]
pub(crate) async fn shared_services<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
) -> Result<Vec<SharedServiceEndpoint>, BackgroundError> {
    Ok(background.shared_services().await)
}

#[tauri::command]
pub(crate) async fn shared_service<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    name: String,
) -> Result<Option<SharedServiceEndpoint>, BackgroundError> {
    Ok(background.resolve_shared_service(&name).await)
}

#[tauri::command]
pub(crate) async fn clear_history<R: Runtime>(
    _app: AppHandle<R>,
    background: State<'_, Background<R>>,
    scope: CommandScope<ServiceScope>,
    id: String,
) -> Result<(), BackgroundError> {
    ensure_scope(&scope, &id)?;
    background.clear_history(&id).await
}
