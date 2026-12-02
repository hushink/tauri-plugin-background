use std::marker::PhantomData;
use std::ops::Deref;
use std::sync::Arc;

use tauri::ipc::{CommandArg, CommandItem, InvokeError};
use tauri::{Manager, Runtime};

use crate::core::error::{BackgroundError, ErrorCode};
use crate::core::manager::{ServiceManager, StopAllResult};
use crate::core::service::ServiceId;
use crate::core::state::{CommandResult, ServicePhase, ServiceSnapshot, StartOutcome, StopOutcome};
use crate::core::typed::ServiceKey;

/// Cloneable handle exposed to Rust callers through [`BackgroundExt`].
#[derive(Clone)]
pub struct Background<R: Runtime> {
    manager: ServiceManager,
    #[cfg(feature = "control")]
    control: Option<Arc<crate::control_plane::ControlServerHandle>>,
    _runtime: PhantomData<fn() -> R>,
}

impl<R: Runtime> Background<R> {
    pub(crate) fn new(manager: ServiceManager) -> Self {
        Self {
            manager,
            #[cfg(feature = "control")]
            control: None,
            _runtime: PhantomData,
        }
    }

    #[cfg(feature = "control")]
    pub(crate) fn with_control(
        mut self,
        control: Option<Arc<crate::control_plane::ControlServerHandle>>,
    ) -> Self {
        self.control = control;
        self
    }

    #[cfg(feature = "control")]
    pub fn control_endpoint(&self) -> Option<&crate::control_plane::ControlEndpoint> {
        self.control.as_ref().map(|server| server.endpoint())
    }

    #[cfg(feature = "control")]
    pub fn control_server(&self) -> Option<Arc<crate::control_plane::ControlServerHandle>> {
        self.control.clone()
    }

    pub fn manager(&self) -> &ServiceManager {
        &self.manager
    }

    pub async fn start(&self, id: &str) -> Result<CommandResult<StartOutcome>, BackgroundError> {
        self.manager.start(id).await
    }

    pub async fn stop(&self, id: &str) -> Result<CommandResult<StopOutcome>, BackgroundError> {
        self.manager.stop(id).await
    }

    pub async fn restart(&self, id: &str) -> Result<CommandResult<StartOutcome>, BackgroundError> {
        self.manager.restart(id).await
    }

    pub async fn kill(&self, id: &str) -> Result<CommandResult<StopOutcome>, BackgroundError> {
        self.manager.kill(id).await
    }

    pub async fn status(&self, id: &str) -> Result<ServiceSnapshot, BackgroundError> {
        self.manager.status(id).await
    }

    /// Returns the current readiness status. Without a dedicated readiness
    /// probe this mirrors the liveness health.
    pub async fn readiness(
        &self,
        id: &str,
    ) -> Result<crate::core::state::HealthStatus, BackgroundError> {
        self.manager.readiness(id).await
    }

    pub async fn list(&self) -> Vec<ServiceSnapshot> {
        self.manager.list().await
    }

    pub async fn stop_all(&self) -> Vec<StopAllResult> {
        self.manager.stop_all().await
    }

    pub async fn stop_many(&self, ids: Vec<ServiceId>) -> Vec<StopAllResult> {
        self.manager.stop_many(ids).await
    }

    pub async fn create(
        &self,
        id: ServiceId,
        kind: &str,
        config: serde_json::Value,
    ) -> Result<ServiceSnapshot, BackgroundError> {
        self.manager.create(id, kind, config).await
    }

    pub async fn remove(&self, id: &str) -> Result<(), BackgroundError> {
        self.manager.remove(id).await
    }

    pub async fn reload_from_factory(
        &self,
        id: ServiceId,
        kind: &str,
        config: serde_json::Value,
    ) -> Result<ServiceSnapshot, BackgroundError> {
        self.manager.reload_from_factory(id, kind, config).await
    }

    pub async fn reload(
        &self,
        id: &str,
        spec: crate::core::spec::ServiceSpec,
    ) -> Result<ServiceSnapshot, BackgroundError> {
        self.manager.reload(id, spec).await
    }

    pub async fn metrics(
        &self,
        id: &str,
    ) -> Result<crate::core::metrics::ServiceMetrics, BackgroundError> {
        self.manager.metrics(id).await
    }

    pub async fn logs(
        &self,
        id: &str,
        limit: Option<usize>,
    ) -> Result<Vec<crate::core::logs::ServiceLog>, BackgroundError> {
        self.manager.logs(id, limit).await
    }

    pub async fn logs_since(
        &self,
        id: &str,
        after: u64,
        limit: Option<usize>,
    ) -> Result<Vec<crate::core::logs::ServiceLog>, BackgroundError> {
        self.manager.logs_since(id, after, limit).await
    }

    pub async fn clear_logs(&self, id: &str) -> Result<(), BackgroundError> {
        self.manager.clear_logs(id).await
    }

    pub async fn enable(
        &self,
        id: &str,
    ) -> Result<crate::core::control::ServiceControlState, BackgroundError> {
        self.manager.enable(id).await
    }

    pub async fn disable(
        &self,
        id: &str,
    ) -> Result<crate::core::control::ServiceControlState, BackgroundError> {
        self.manager.disable(id).await
    }

    pub async fn state(
        &self,
        id: &str,
    ) -> Result<crate::core::control::ServiceControlState, BackgroundError> {
        self.manager.state(id).await
    }

    pub async fn states(&self) -> Vec<crate::core::control::ServiceControlState> {
        self.manager.states().await
    }

    pub async fn shared_services(&self) -> Vec<crate::core::discovery::SharedServiceEndpoint> {
        self.manager.shared_services().await
    }

    pub async fn resolve_shared_service(
        &self,
        name: &str,
    ) -> Option<crate::core::discovery::SharedServiceEndpoint> {
        self.manager.resolve_shared_service(name).await
    }

    pub async fn shared_registry_path(&self) -> Option<std::path::PathBuf> {
        self.manager.shared_registry_path().await
    }

    /// Returns the typed client/handle published by a running service.
    ///
    /// The [`ServiceKey`] binds the service id and the value type at compile
    /// time, so a command cannot accidentally request the wrong type.
    pub async fn typed_service<T>(&self, key: &ServiceKey<T>) -> Result<Arc<T>, BackgroundError>
    where
        T: Send + Sync + 'static,
    {
        let snapshot = self.manager.status(key.id_str()).await?;
        if snapshot.phase != ServicePhase::Running {
            return Err(BackgroundError::new(
                ErrorCode::NotReady,
                format!(
                    "service '{}' is not running (phase {:?})",
                    key.id_str(),
                    snapshot.phase
                ),
            )
            .with_service_id(key.id()));
        }
        self.manager.typed_registry().get_ready(key).ok_or_else(|| {
            BackgroundError::new(
                ErrorCode::NotFound,
                format!(
                    "service '{}' is running but did not publish this typed value",
                    key.id_str()
                ),
            )
            .with_service_id(key.id())
        })
    }

    /// Returns a typed value published by a running service id without a
    /// compile-time key. Intended for runtime-configured adapters such as the
    /// gRPC and WebSocket clients.
    pub async fn typed_service_by_id<T>(&self, id: &str) -> Result<Arc<T>, BackgroundError>
    where
        T: Send + Sync + 'static,
    {
        let service_id = ServiceId::new(id);
        let snapshot = self.manager.status(id).await?;
        if snapshot.phase != ServicePhase::Running {
            return Err(BackgroundError::new(
                ErrorCode::NotReady,
                format!("service '{id}' is not running (phase {:?})", snapshot.phase),
            )
            .with_service_id(service_id));
        }
        self.manager
            .typed_registry()
            .get_ready_by_id(&service_id)
            .ok_or_else(|| {
                BackgroundError::new(
                    ErrorCode::NotFound,
                    format!("service '{id}' is running but did not publish this typed value"),
                )
                .with_service_id(service_id)
            })
    }

    pub async fn history(
        &self,
        id: &str,
        limit: Option<usize>,
    ) -> Result<Vec<crate::core::history::ServiceAuditEntry>, BackgroundError> {
        self.manager.history(id, limit).await
    }

    pub async fn clear_history(&self, id: &str) -> Result<(), BackgroundError> {
        self.manager.clear_history(id).await
    }

    pub async fn shutdown(&self) {
        #[cfg(feature = "control")]
        if let Some(control) = &self.control {
            control.shutdown().await;
        }
        self.manager.shutdown().await;
    }
}

/// Tauri command argument that resolves a typed value by type only.
///
/// This is ergonomic when exactly one running service publishes `T`. Use
/// [`Background::typed_service`] with a [`ServiceKey`] when multiple services
/// can publish the same type.
#[derive(Clone)]
pub struct TypedService<T> {
    value: Arc<T>,
}

impl<T> TypedService<T> {
    pub fn new(value: Arc<T>) -> Self {
        Self { value }
    }

    pub fn into_inner(self) -> Arc<T> {
        self.value
    }
}

impl<T> Deref for TypedService<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.value
    }
}

impl<T> AsRef<T> for TypedService<T> {
    fn as_ref(&self) -> &T {
        &self.value
    }
}

impl<'de, R, T> CommandArg<'de, R> for TypedService<T>
where
    R: Runtime,
    T: Send + Sync + 'static,
{
    fn from_command(command: CommandItem<'de, R>) -> Result<Self, InvokeError> {
        let Some(background) = command.message.webview_ref().try_state::<Background<R>>() else {
            return Err(InvokeError::from(
                "background plugin is not managed for this webview",
            ));
        };
        let value = background
            .manager()
            .typed_registry()
            .unique_ready::<T>()
            .map_err(|error| InvokeError::from(error.to_string()))?;
        Ok(Self { value })
    }
}

/// Extensions to Tauri contexts for accessing the background service handle.
pub trait BackgroundExt<R: Runtime> {
    fn background(&self) -> &Background<R>;
}

impl<R: Runtime, T: Manager<R>> BackgroundExt<R> for T {
    fn background(&self) -> &Background<R> {
        self.state::<Background<R>>().inner()
    }
}
