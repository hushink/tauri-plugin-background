use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tokio::sync::{RwLock, Semaphore, mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;

use crate::core::control::ServiceControlState;
use crate::core::discovery::{SharedRegistry, SharedServiceEndpoint};
use crate::core::error::{BackgroundError, ErrorCode};
use crate::core::events::EventSink;
use crate::core::factory::ServiceFactory;
use crate::core::history::{HistoryBuffer, ServiceAuditEntry};
use crate::core::lifecycle::LifecycleState;
use crate::core::logs::{LogBuffer, ServiceLog};
use crate::core::metrics::ServiceMetrics;
use crate::core::service::ServiceId;
use crate::core::spec::ServiceSpec;
use crate::core::state::{
    CommandResult, HealthStatus, ServicePhase, ServiceSnapshot, StartOutcome, StopOutcome,
};
use crate::core::state_store::{DesiredState, StatePersistence};
use crate::core::supervisor::{Command, ServiceActor};
use crate::core::typed::{ServiceKey, TypedServiceRegistry};

/// Default per-service retained log lines.
pub const DEFAULT_LOG_CAPACITY: usize = 500;
/// Default per-service retained audit entries.
pub const DEFAULT_HISTORY_CAPACITY: usize = 200;

#[derive(Debug, Clone, Copy)]
pub struct ManagerConfig {
    pub max_concurrent_starts: usize,
    /// Maximum number of registered services. Registration beyond this limit
    /// fails with `LIMIT_EXCEEDED`.
    pub max_services: usize,
    pub shutdown_timeout: Duration,
    /// How long a dependent start waits for a restarting dependency to become
    /// ready before failing with `START_TIMEOUT`.
    pub dependency_timeout: Duration,
}

impl Default for ManagerConfig {
    fn default() -> Self {
        Self {
            max_concurrent_starts: 8,
            max_services: 1_024,
            shutdown_timeout: Duration::from_secs(10),
            dependency_timeout: Duration::from_secs(60),
        }
    }
}

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StopAllResult {
    pub id: ServiceId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outcome: Option<StopOutcome>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<BackgroundError>,
}

struct ServiceHandle {
    cmd_tx: mpsc::Sender<Command>,
    snapshot_rx: watch::Receiver<ServiceSnapshot>,
    readiness_rx: watch::Receiver<HealthStatus>,
    actor: JoinHandle<()>,
    dynamic: bool,
    managed: bool,
    depends_on: Vec<ServiceId>,
    healthy_dependencies: HashSet<ServiceId>,
    has_health: bool,
    restart_dependents: bool,
    spec: ServiceSpec,
}

struct ServiceBackup {
    spec: ServiceSpec,
    dynamic: bool,
    managed: bool,
}

struct ManagerInner {
    services: RwLock<HashMap<ServiceId, ServiceHandle>>,
    factories: RwLock<HashMap<&'static str, Arc<dyn ServiceFactory>>>,
    events: Arc<dyn EventSink>,
    logs: Arc<LogBuffer>,
    history: Arc<HistoryBuffer>,
    disabled: RwLock<HashSet<ServiceId>>,
    desired: RwLock<HashMap<ServiceId, DesiredState>>,
    shutting_down: AtomicBool,
    state_persistence: Option<Arc<dyn StatePersistence>>,
    state_lock: Mutex<()>,
    shared_registry: RwLock<Option<Arc<SharedRegistry>>>,
    typed: Arc<TypedServiceRegistry>,
    semaphore: Arc<Semaphore>,
    config: ManagerConfig,
}

/// Registry and command gateway for all managed services.
#[derive(Clone)]
pub struct ServiceManager {
    inner: Arc<ManagerInner>,
}

impl ServiceManager {
    pub fn new(events: Arc<dyn EventSink>, config: ManagerConfig) -> Self {
        Self::new_with_observability(
            events,
            config,
            Arc::new(LogBuffer::new(DEFAULT_LOG_CAPACITY)),
            Arc::new(HistoryBuffer::new(DEFAULT_HISTORY_CAPACITY)),
        )
    }

    /// Creates a manager whose event sink must record logs into the same
    /// `LogBuffer`; the Tauri plugin wires a recording sink this way.
    pub fn new_with_logs(
        events: Arc<dyn EventSink>,
        config: ManagerConfig,
        logs: Arc<LogBuffer>,
    ) -> Self {
        Self::new_with_observability(
            events,
            config,
            logs,
            Arc::new(HistoryBuffer::new(DEFAULT_HISTORY_CAPACITY)),
        )
    }

    /// Creates a manager with externally owned log and audit buffers.
    pub fn new_with_observability(
        events: Arc<dyn EventSink>,
        config: ManagerConfig,
        logs: Arc<LogBuffer>,
        history: Arc<HistoryBuffer>,
    ) -> Self {
        Self::from_parts(
            events,
            config,
            logs,
            history,
            HashSet::new(),
            HashMap::new(),
            None,
        )
    }

    /// Creates a manager with default observability buffers and optional
    /// enable/disable persistence.
    pub fn new_with_state(
        events: Arc<dyn EventSink>,
        config: ManagerConfig,
        state_persistence: Option<Arc<dyn StatePersistence>>,
    ) -> Result<Self, BackgroundError> {
        Self::new_with_observability_and_state(
            events,
            config,
            Arc::new(LogBuffer::new(DEFAULT_LOG_CAPACITY)),
            Arc::new(HistoryBuffer::new(DEFAULT_HISTORY_CAPACITY)),
            state_persistence,
        )
    }

    /// Creates a manager with externally owned buffers and optional
    /// enable/disable persistence.
    pub fn new_with_observability_and_state(
        events: Arc<dyn EventSink>,
        config: ManagerConfig,
        logs: Arc<LogBuffer>,
        history: Arc<HistoryBuffer>,
        state_persistence: Option<Arc<dyn StatePersistence>>,
    ) -> Result<Self, BackgroundError> {
        let (disabled, desired) = match state_persistence.as_ref() {
            Some(store) => (store.load()?, store.load_desired()?),
            None => (HashSet::new(), HashMap::new()),
        };
        Ok(Self::from_parts(
            events,
            config,
            logs,
            history,
            disabled,
            desired,
            state_persistence,
        ))
    }

    fn from_parts(
        events: Arc<dyn EventSink>,
        config: ManagerConfig,
        logs: Arc<LogBuffer>,
        history: Arc<HistoryBuffer>,
        disabled: HashSet<ServiceId>,
        desired: HashMap<ServiceId, DesiredState>,
        state_persistence: Option<Arc<dyn StatePersistence>>,
    ) -> Self {
        let semaphore = Arc::new(Semaphore::new(config.max_concurrent_starts.max(1)));
        Self {
            inner: Arc::new(ManagerInner {
                services: RwLock::new(HashMap::new()),
                factories: RwLock::new(HashMap::new()),
                events,
                logs,
                history,
                disabled: RwLock::new(disabled),
                desired: RwLock::new(desired),
                shutting_down: AtomicBool::new(false),
                state_persistence,
                state_lock: Mutex::new(()),
                shared_registry: RwLock::new(None),
                typed: Arc::new(TypedServiceRegistry::default()),
                semaphore,
                config,
            }),
        }
    }

    pub fn config(&self) -> ManagerConfig {
        self.inner.config
    }

    pub fn log_buffer(&self) -> &Arc<LogBuffer> {
        &self.inner.logs
    }

    pub fn history_buffer(&self) -> &Arc<HistoryBuffer> {
        &self.inner.history
    }

    pub fn typed_registry(&self) -> &Arc<TypedServiceRegistry> {
        &self.inner.typed
    }

    /// Returns a typed value published by a running service. This is a
    /// synchronous read intended for command handlers; use
    /// [`crate::plugin::Background::typed_service`] for a phase-checked async
    /// lookup.
    pub fn typed_service<T>(&self, key: &ServiceKey<T>) -> Option<Arc<T>>
    where
        T: Send + Sync + 'static,
    {
        self.inner.typed.get(key)
    }

    /// Installs the cross-process registry. Register services after this call
    /// so their actors can publish endpoint updates.
    pub async fn set_shared_registry(&self, registry: Arc<SharedRegistry>) {
        *self.inner.shared_registry.write().await = Some(registry);
    }

    pub async fn shared_registry(&self) -> Option<Arc<SharedRegistry>> {
        self.inner.shared_registry.read().await.clone()
    }

    pub async fn shared_registry_path(&self) -> Option<std::path::PathBuf> {
        self.inner
            .shared_registry
            .read()
            .await
            .as_ref()
            .map(|registry| registry.path().to_path_buf())
    }

    pub async fn shared_services(&self) -> Vec<SharedServiceEndpoint> {
        self.inner
            .shared_registry
            .read()
            .await
            .as_ref()
            .map(|registry| registry.snapshot().services.into_values().collect())
            .unwrap_or_default()
    }

    pub async fn resolve_shared_service(&self, name: &str) -> Option<SharedServiceEndpoint> {
        self.inner
            .shared_registry
            .read()
            .await
            .as_ref()
            .and_then(|registry| registry.resolve(name))
    }

    pub async fn register_factory(
        &self,
        factory: Arc<dyn ServiceFactory>,
    ) -> Result<(), BackgroundError> {
        let kind = factory.kind();
        let mut factories = self.inner.factories.write().await;
        if factories.contains_key(kind) {
            return Err(BackgroundError::new(
                ErrorCode::AlreadyExists,
                format!("factory kind '{kind}' is already registered"),
            ));
        }
        factories.insert(kind, factory);
        Ok(())
    }

    pub async fn factory(&self, kind: &str) -> Option<Arc<dyn ServiceFactory>> {
        self.inner.factories.read().await.get(kind).cloned()
    }

    pub async fn register(&self, spec: ServiceSpec) -> Result<(), BackgroundError> {
        self.register_spec(spec, false).await
    }

    /// Registers a service owned by a watched config file. Managed services can
    /// be reconciled by [`Self::apply_changes`].
    pub async fn register_managed(&self, spec: ServiceSpec) -> Result<(), BackgroundError> {
        self.register_spec_inner(spec, false, true).await
    }

    async fn register_spec(&self, spec: ServiceSpec, dynamic: bool) -> Result<(), BackgroundError> {
        self.register_spec_inner(spec, dynamic, false).await
    }

    async fn register_spec_inner(
        &self,
        mut spec: ServiceSpec,
        dynamic: bool,
        managed: bool,
    ) -> Result<(), BackgroundError> {
        let id = spec.service.meta().id.clone();
        let depends_on = spec.depends_on.clone();
        let healthy_dependencies: HashSet<ServiceId> =
            spec.healthy_dependencies.iter().cloned().collect();
        let has_health = spec.health.is_some();
        let restart_dependents = spec.restart_dependents;
        let shared_registry = self.inner.shared_registry.read().await.clone();
        if spec.share.is_some() && shared_registry.is_none() {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "shared services require sharedRegistryPath or a detected share at startup",
            )
            .with_service_id(id));
        }
        if let Some(registry) = &shared_registry {
            spec.shared_registry_path = Some(registry.path().to_path_buf());
            if let Some(share) = &spec.share {
                let alias = share.alias(&id);
                if let Some(existing) = registry.resolve(&alias)
                    && existing.service_id != id
                {
                    return Err(BackgroundError::new(
                        ErrorCode::InvalidConfig,
                        format!(
                            "shared alias '{alias}' is already published by service '{}'",
                            existing.service_id
                        ),
                    )
                    .with_service_id(id));
                }
            }
        }
        let initial =
            LifecycleState::new(spec.service.meta().clone(), spec.auto_start).snapshot(now_ms());
        let (snapshot_tx, snapshot_rx) = watch::channel(initial);
        let (readiness_tx, readiness_rx) = watch::channel(HealthStatus::Unknown);
        let (cmd_tx, cmd_rx) = mpsc::channel(64);

        let mut services = self.inner.services.write().await;
        if services.contains_key(&id) {
            return Err(BackgroundError::new(
                ErrorCode::DuplicateId,
                format!("service '{id}' is already registered"),
            )
            .with_service_id(id));
        }
        if services.len() >= self.inner.config.max_services {
            return Err(BackgroundError::new(
                ErrorCode::LimitExceeded,
                format!(
                    "service limit of {} registrations reached",
                    self.inner.config.max_services
                ),
            )
            .with_service_id(id));
        }

        if let Some(dependency) = spec
            .healthy_dependencies
            .iter()
            .find(|dependency| !spec.depends_on.contains(dependency))
        {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                format!(
                    "health requirement '{dependency}' for service '{id}' must also be listed in depends_on"
                ),
            )
            .with_service_id(id));
        }
        #[cfg(feature = "tracing")]
        tracing::info!(
            service = %id,
            kind = %spec.service.meta().kind,
            "service registered"
        );
        let handle_spec = spec.clone();
        let (recovery_tx, recovery_rx) = mpsc::unbounded_channel();
        let actor = ServiceActor::new(
            spec,
            self.inner.events.clone(),
            snapshot_tx,
            readiness_tx,
            cmd_rx,
            self.inner.semaphore.clone(),
            shared_registry,
            self.inner.typed.clone(),
            recovery_tx,
        );
        let actor_task = tokio::spawn(actor.run());
        services.insert(
            id.clone(),
            ServiceHandle {
                cmd_tx,
                snapshot_rx,
                readiness_rx,
                actor: actor_task,
                dynamic,
                managed,
                depends_on,
                healthy_dependencies,
                has_health,
                restart_dependents,
                spec: handle_spec,
            },
        );
        drop(services);
        self.spawn_recovery_listener(id, recovery_rx);
        Ok(())
    }

    fn spawn_recovery_listener(&self, id: ServiceId, mut recovery_rx: mpsc::UnboundedReceiver<()>) {
        let weak = Arc::downgrade(&self.inner);
        tokio::spawn(async move {
            while recovery_rx.recv().await.is_some() {
                while recovery_rx.try_recv().is_ok() {}
                let Some(inner) = weak.upgrade() else {
                    return;
                };
                ServiceManager { inner }
                    .restart_dependents_after_recovery(&id)
                    .await;
            }
        });
    }

    /// Starts a service after recursively starting its dependencies and
    /// waiting for them to become ready.
    pub async fn start(&self, id: &str) -> Result<CommandResult<StartOutcome>, BackgroundError> {
        let mut visiting = HashSet::new();
        self.start_inner(id, &mut visiting, true).await
    }

    async fn start_inner(
        &self,
        id: &str,
        visiting: &mut HashSet<ServiceId>,
        persist_desired: bool,
    ) -> Result<CommandResult<StartOutcome>, BackgroundError> {
        let service_id = ServiceId::new(id);
        if self.is_disabled(&service_id).await {
            return Err(disabled_error(&service_id));
        }
        if !visiting.insert(service_id.clone()) {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                format!("service dependency cycle detected at '{id}'"),
            )
            .with_service_id(service_id));
        }

        let (dependencies, healthy_dependencies) = {
            let services = self.inner.services.read().await;
            let handle = services.get(&service_id).ok_or_else(|| {
                BackgroundError::new(ErrorCode::NotFound, format!("service '{id}' not found"))
                    .with_service_id(service_id.clone())
            })?;
            (
                handle.depends_on.clone(),
                handle.healthy_dependencies.clone(),
            )
        };

        for dependency in dependencies {
            let require_healthy = healthy_dependencies.contains(&dependency);
            Box::pin(self.start_inner(dependency.as_str(), visiting, persist_desired)).await?;
            self.wait_until_ready(&dependency, &service_id, require_healthy)
                .await?;
        }

        visiting.remove(&service_id);
        let result = self.send_start(id).await?;
        self.record_desired(&service_id, DesiredState::Running, persist_desired)
            .await?;
        Ok(result)
    }

    async fn service_watches(
        &self,
        id: &ServiceId,
    ) -> Result<
        (
            watch::Receiver<ServiceSnapshot>,
            watch::Receiver<HealthStatus>,
            bool,
        ),
        BackgroundError,
    > {
        let services = self.inner.services.read().await;
        services
            .get(id)
            .map(|handle| {
                (
                    handle.snapshot_rx.clone(),
                    handle.readiness_rx.clone(),
                    handle.has_health,
                )
            })
            .ok_or_else(|| {
                BackgroundError::new(ErrorCode::NotFound, format!("service '{id}' not found"))
                    .with_service_id(id.clone())
            })
    }

    async fn wait_until_ready(
        &self,
        dependency: &ServiceId,
        dependent: &ServiceId,
        require_healthy: bool,
    ) -> Result<(), BackgroundError> {
        let (mut snapshot_rx, mut readiness_rx, has_health) =
            self.service_watches(dependency).await?;
        if require_healthy && !has_health {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                format!(
                    "service '{dependent}' requires dependency '{dependency}' to be healthy, but that dependency has no health probe"
                ),
            )
            .with_service_id(dependent.clone()));
        }

        let deadline = Instant::now() + self.inner.config.dependency_timeout;
        loop {
            let phase = snapshot_rx.borrow().phase;
            match phase {
                ServicePhase::Running => {
                    if !require_healthy || *readiness_rx.borrow() == HealthStatus::Healthy {
                        return Ok(());
                    }
                }
                ServicePhase::Failed | ServicePhase::Stopped => {
                    return Err(BackgroundError::new(
                        ErrorCode::StartFailed,
                        format!("dependency '{dependency}' is {phase:?}"),
                    )
                    .with_service_id(dependency.clone()));
                }
                _ => {}
            }

            tokio::select! {
                changed = snapshot_rx.changed() => {
                    if changed.is_err() {
                        return Err(BackgroundError::new(
                            ErrorCode::NotFound,
                            format!("service '{dependency}' is no longer available"),
                        )
                        .with_service_id(dependency.clone()));
                    }
                }
                changed = readiness_rx.changed() => {
                    if changed.is_err() {
                        return Err(BackgroundError::new(
                            ErrorCode::NotFound,
                            format!("service '{dependency}' is no longer available"),
                        )
                        .with_service_id(dependency.clone()));
                    }
                }
                _ = tokio::time::sleep_until(deadline) => {
                    return Err(BackgroundError::new(
                        ErrorCode::StartTimeout,
                        format!("dependency '{dependency}' did not become ready in time"),
                    )
                    .with_service_id(dependency.clone()));
                }
            }
        }
    }

    /// Stops dependents first, then the service itself.
    pub async fn stop(&self, id: &str) -> Result<CommandResult<StopOutcome>, BackgroundError> {
        let mut visiting = HashSet::new();
        self.stop_inner(id, &mut visiting, true).await
    }

    async fn stop_inner(
        &self,
        id: &str,
        visiting: &mut HashSet<ServiceId>,
        persist_desired: bool,
    ) -> Result<CommandResult<StopOutcome>, BackgroundError> {
        let service_id = ServiceId::new(id);
        if !visiting.insert(service_id.clone()) {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                format!("service dependency cycle detected at '{id}'"),
            )
            .with_service_id(service_id));
        }

        for dependent in self.active_dependents(&service_id).await {
            Box::pin(self.stop_inner(dependent.as_str(), visiting, persist_desired)).await?;
            self.wait_until_stopped(&dependent).await?;
        }

        let result = self.send_stop(id).await?;
        self.record_desired(&service_id, DesiredState::Stopped, persist_desired)
            .await?;
        Ok(result)
    }

    /// Restarts a service and, by default, all active transitive dependents so
    /// they reinitialize against the new instance. Disable propagation with
    /// [`ServiceSpec::restart_dependents`].
    pub async fn restart(&self, id: &str) -> Result<CommandResult<StartOutcome>, BackgroundError> {
        let service_id = ServiceId::new(id);
        if self.is_disabled(&service_id).await {
            return Err(disabled_error(&service_id));
        }
        self.restart_with_dependents(&service_id).await
    }

    async fn restart_single(
        &self,
        id: &str,
    ) -> Result<CommandResult<StartOutcome>, BackgroundError> {
        let tx = self.command_sender(id).await?;
        let (reply_tx, reply_rx) = oneshot::channel();
        tx.send(Command::Restart(reply_tx))
            .await
            .map_err(|_| self.internal_error(id, "service actor is not running"))?;
        let result = reply_rx
            .await
            .map_err(|_| self.internal_error(id, "service actor dropped the response"))??;
        self.record_desired(&ServiceId::new(id), DesiredState::Running, true)
            .await?;
        Ok(result)
    }

    async fn restart_with_dependents(
        &self,
        id: &ServiceId,
    ) -> Result<CommandResult<StartOutcome>, BackgroundError> {
        let propagate = {
            let services = self.inner.services.read().await;
            services
                .get(id)
                .map(|handle| handle.restart_dependents)
                .unwrap_or(false)
        };
        let levels = if propagate {
            self.active_dependents_by_depth(id).await
        } else {
            Vec::new()
        };

        // Stop deepest dependents first so none observes the dependency while
        // it is being replaced.
        for level in levels.iter().rev() {
            for dependent in level {
                let _ = self.stop(dependent.as_str()).await;
            }
        }

        let result = self.restart_single(id.as_str()).await;
        let response = match result {
            Ok(response) => response,
            Err(error) => return Err(error),
        };

        if !levels.is_empty() && response.snapshot.phase != ServicePhase::Running {
            self.wait_until_ready(id, id, false).await?;
        }
        self.restart_dependent_levels(&levels).await;
        Ok(response)
    }

    async fn restart_dependents_after_recovery(&self, id: &ServiceId) {
        let propagate = {
            let services = self.inner.services.read().await;
            services
                .get(id)
                .map(|handle| handle.restart_dependents)
                .unwrap_or(false)
        };
        if !propagate {
            return;
        }
        let levels = self.active_dependents_by_depth(id).await;
        self.restart_dependent_levels(&levels).await;
    }

    async fn restart_dependent_levels(&self, levels: &[Vec<ServiceId>]) {
        for level in levels {
            for dependent in level {
                if self.is_disabled(dependent).await {
                    continue;
                }
                let _ = self.restart_single(dependent.as_str()).await;
            }
            for dependent in level {
                if self.is_disabled(dependent).await {
                    continue;
                }
                let _ = self.wait_until_ready(dependent, dependent, false).await;
            }
        }
    }

    /// Returns active transitive dependents grouped by distance from `id`.
    /// Each level is sorted for deterministic restart order.
    async fn active_dependents_by_depth(&self, id: &ServiceId) -> Vec<Vec<ServiceId>> {
        let services = self.inner.services.read().await;
        let mut visited = HashSet::new();
        visited.insert(id.clone());
        let mut frontier = vec![id.clone()];
        let mut levels = Vec::new();

        while !frontier.is_empty() {
            let mut next_frontier = Vec::new();
            let mut active = Vec::new();
            for parent in &frontier {
                for (candidate, handle) in services.iter() {
                    if !handle.depends_on.contains(parent) || !visited.insert(candidate.clone()) {
                        continue;
                    }
                    next_frontier.push(candidate.clone());
                    if is_active(handle.snapshot_rx.borrow().phase) {
                        active.push(candidate.clone());
                    }
                }
            }
            active.sort_by(|a, b| a.as_str().cmp(b.as_str()));
            if !active.is_empty() {
                levels.push(active);
            }
            frontier = next_frontier;
        }
        levels
    }

    /// Force-kills dependents' dependents with a graceful stop first, then
    /// force-kills the service.
    pub async fn kill(&self, id: &str) -> Result<CommandResult<StopOutcome>, BackgroundError> {
        let mut visiting = HashSet::new();
        self.kill_inner(id, &mut visiting).await
    }

    async fn kill_inner(
        &self,
        id: &str,
        visiting: &mut HashSet<ServiceId>,
    ) -> Result<CommandResult<StopOutcome>, BackgroundError> {
        let service_id = ServiceId::new(id);
        if !visiting.insert(service_id.clone()) {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                format!("service dependency cycle detected at '{id}'"),
            )
            .with_service_id(service_id));
        }

        for dependent in self.active_dependents(&service_id).await {
            Box::pin(self.stop_inner(dependent.as_str(), visiting, true)).await?;
            self.wait_until_stopped(&dependent).await?;
        }

        let result = self.send_kill(id).await?;
        self.record_desired(&service_id, DesiredState::Stopped, true)
            .await?;
        Ok(result)
    }

    async fn send_start(&self, id: &str) -> Result<CommandResult<StartOutcome>, BackgroundError> {
        let tx = self.command_sender(id).await?;
        let (reply_tx, reply_rx) = oneshot::channel();
        tx.send(Command::Start(reply_tx))
            .await
            .map_err(|_| self.internal_error(id, "service actor is not running"))?;
        reply_rx
            .await
            .map_err(|_| self.internal_error(id, "service actor dropped the response"))?
    }

    async fn send_stop(&self, id: &str) -> Result<CommandResult<StopOutcome>, BackgroundError> {
        let tx = self.command_sender(id).await?;
        let (reply_tx, reply_rx) = oneshot::channel();
        tx.send(Command::Stop(reply_tx))
            .await
            .map_err(|_| self.internal_error(id, "service actor is not running"))?;
        reply_rx
            .await
            .map_err(|_| self.internal_error(id, "service actor dropped the response"))?
    }

    async fn send_kill(&self, id: &str) -> Result<CommandResult<StopOutcome>, BackgroundError> {
        let tx = self.command_sender(id).await?;
        let (reply_tx, reply_rx) = oneshot::channel();
        tx.send(Command::Kill(reply_tx))
            .await
            .map_err(|_| self.internal_error(id, "service actor is not running"))?;
        reply_rx
            .await
            .map_err(|_| self.internal_error(id, "service actor dropped the response"))?
    }

    async fn active_dependents(&self, id: &ServiceId) -> Vec<ServiceId> {
        let services = self.inner.services.read().await;
        let mut dependents: Vec<ServiceId> = services
            .iter()
            .filter(|(_, handle)| {
                handle.depends_on.contains(id) && is_active(handle.snapshot_rx.borrow().phase)
            })
            .map(|(service_id, _)| service_id.clone())
            .collect();
        dependents.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        dependents
    }

    async fn wait_until_stopped(&self, dependency: &ServiceId) -> Result<(), BackgroundError> {
        let (mut receiver, _, _) = self.service_watches(dependency).await?;
        let deadline = Instant::now() + self.inner.config.dependency_timeout;
        loop {
            let phase = receiver.borrow().phase;
            match phase {
                ServicePhase::Stopped | ServicePhase::Failed => return Ok(()),
                _ => {}
            }

            tokio::select! {
                changed = receiver.changed() => {
                    if changed.is_err() {
                        return Err(BackgroundError::new(
                            ErrorCode::NotFound,
                            format!("service '{dependency}' is no longer available"),
                        )
                        .with_service_id(dependency.clone()));
                    }
                }
                _ = tokio::time::sleep_until(deadline) => {
                    return Err(BackgroundError::new(
                        ErrorCode::StopTimeout,
                        format!("dependent '{dependency}' did not stop in time"),
                    )
                    .with_service_id(dependency.clone()));
                }
            }
        }
    }

    /// Returns the current readiness status for a registered service.
    ///
    /// Without a dedicated readiness probe this mirrors the liveness health.
    pub async fn readiness(&self, id: &str) -> Result<HealthStatus, BackgroundError> {
        let service_id = ServiceId::new(id);
        let (_, readiness, _) = self.service_watches(&service_id).await?;
        Ok(*readiness.borrow())
    }

    pub async fn status(&self, id: &str) -> Result<ServiceSnapshot, BackgroundError> {
        let service_id = ServiceId::new(id);
        let services = self.inner.services.read().await;
        let handle = services.get(&service_id).ok_or_else(|| {
            BackgroundError::new(ErrorCode::NotFound, format!("service '{id}' not found"))
                .with_service_id(service_id)
        })?;
        Ok(handle.snapshot_rx.borrow().clone().with_uptime_at(now_ms()))
    }

    /// Returns lifecycle and runtime metrics for a registered service.
    pub async fn metrics(&self, id: &str) -> Result<ServiceMetrics, BackgroundError> {
        let tx = self.command_sender(id).await?;
        let (reply_tx, reply_rx) = oneshot::channel();
        tx.send(Command::Metrics(reply_tx))
            .await
            .map_err(|_| self.internal_error(id, "service actor is not running"))?;
        reply_rx
            .await
            .map_err(|_| self.internal_error(id, "service actor dropped the response"))?
    }

    /// Returns retained log lines for a registered service, oldest-first.
    /// `limit` selects the newest `N`; `None` returns all retained lines.
    pub async fn logs(
        &self,
        id: &str,
        limit: Option<usize>,
    ) -> Result<Vec<ServiceLog>, BackgroundError> {
        let service_id = self.ensure_registered(id).await?;
        Ok(self.inner.logs.get(&service_id, limit))
    }

    /// Returns up to `limit` lines newer than `after`, oldest-first.
    pub async fn logs_since(
        &self,
        id: &str,
        after: u64,
        limit: Option<usize>,
    ) -> Result<Vec<ServiceLog>, BackgroundError> {
        let service_id = self.ensure_registered(id).await?;
        Ok(self.inner.logs.get_since(&service_id, after, limit))
    }

    /// Clears the in-memory log history for one service.
    pub async fn clear_logs(&self, id: &str) -> Result<(), BackgroundError> {
        let service_id = self.ensure_registered(id).await?;
        self.inner.logs.clear(&service_id);
        Ok(())
    }

    /// Clears the in-memory log history for every service.
    pub async fn clear_all_logs(&self) {
        self.inner.logs.clear_all();
    }

    /// Returns retained audit entries for a registered service, oldest-first.
    pub async fn history(
        &self,
        id: &str,
        limit: Option<usize>,
    ) -> Result<Vec<ServiceAuditEntry>, BackgroundError> {
        let service_id = self.ensure_registered(id).await?;
        Ok(self.inner.history.get(&service_id, limit))
    }

    /// Clears the in-memory audit history for one service.
    pub async fn clear_history(&self, id: &str) -> Result<(), BackgroundError> {
        let service_id = self.ensure_registered(id).await?;
        self.inner.history.clear(&service_id);
        Ok(())
    }

    /// Clears the in-memory audit history for every service.
    pub async fn clear_all_history(&self) {
        self.inner.history.clear_all();
    }

    /// Returns enable/disable state for one service.
    pub async fn state(&self, id: &str) -> Result<ServiceControlState, BackgroundError> {
        let service_id = self.ensure_registered(id).await?;
        let snapshot = self.status(id).await?;
        let enabled = !self.inner.disabled.read().await.contains(&service_id);
        Ok(ServiceControlState {
            id: snapshot.meta.id,
            enabled,
            auto_start: snapshot.auto_start,
        })
    }

    /// Returns enable/disable state for every service, sorted by id.
    pub async fn states(&self) -> Vec<ServiceControlState> {
        let disabled = self.inner.disabled.read().await.clone();
        self.list()
            .await
            .into_iter()
            .map(|snapshot| ServiceControlState {
                enabled: !disabled.contains(&snapshot.meta.id),
                id: snapshot.meta.id,
                auto_start: snapshot.auto_start,
            })
            .collect()
    }

    /// Disables a service: stops it, persists the state, and blocks future
    /// `start`/`restart`/auto-start calls with `DISABLED`.
    pub async fn disable(&self, id: &str) -> Result<ServiceControlState, BackgroundError> {
        let service_id = self.ensure_registered(id).await?;
        {
            let mut disabled = self.inner.disabled.write().await;
            if !disabled.contains(&service_id) {
                let mut prospective = disabled.clone();
                prospective.insert(service_id.clone());
                self.save_disabled(&prospective)?;
                *disabled = prospective;
            }
        }
        self.stop(id).await?;
        self.state(id).await
    }

    /// Enables a disabled service. This does not start it automatically.
    pub async fn enable(&self, id: &str) -> Result<ServiceControlState, BackgroundError> {
        let service_id = self.ensure_registered(id).await?;
        let was_disabled = {
            let mut disabled = self.inner.disabled.write().await;
            if disabled.contains(&service_id) {
                let mut prospective = disabled.clone();
                prospective.remove(&service_id);
                self.save_disabled(&prospective)?;
                *disabled = prospective;
                true
            } else {
                false
            }
        };
        if was_disabled {
            // `disable` stops the service and therefore records a durable
            // `stopped` intent. Enabling means "allowed again", not "stay
            // stopped", so drop that intent and fall back to `autoStart`.
            self.clear_desired_state(&service_id).await?;
        }
        self.state(id).await
    }

    async fn is_disabled(&self, id: &ServiceId) -> bool {
        self.inner.disabled.read().await.contains(id)
    }

    fn save_disabled(&self, disabled: &HashSet<ServiceId>) -> Result<(), BackgroundError> {
        let _guard = self
            .inner
            .state_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match &self.inner.state_persistence {
            Some(store) => store.save(disabled),
            None => Ok(()),
        }
    }

    async fn record_desired(
        &self,
        id: &ServiceId,
        state: DesiredState,
        persist: bool,
    ) -> Result<(), BackgroundError> {
        if self.inner.shutting_down.load(Ordering::SeqCst) {
            return Ok(());
        }
        let snapshot = {
            let mut desired = self.inner.desired.write().await;
            if desired.get(id) == Some(&state) {
                return Ok(());
            }
            desired.insert(id.clone(), state);
            desired.clone()
        };
        if persist {
            self.save_desired(&snapshot)
        } else {
            Ok(())
        }
    }

    /// Persists the current desired-state map once after a batch operation.
    async fn flush_desired(&self) -> Result<(), BackgroundError> {
        if self.inner.shutting_down.load(Ordering::SeqCst) {
            return Ok(());
        }
        let snapshot = self.inner.desired.read().await.clone();
        self.save_desired(&snapshot)
    }

    fn save_desired(
        &self,
        desired: &HashMap<ServiceId, DesiredState>,
    ) -> Result<(), BackgroundError> {
        let _guard = self
            .inner
            .state_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match &self.inner.state_persistence {
            Some(store) => store.save_desired(desired),
            None => Ok(()),
        }
    }

    async fn clear_desired_state(&self, id: &ServiceId) -> Result<(), BackgroundError> {
        let snapshot = {
            let mut desired = self.inner.desired.write().await;
            if desired.remove(id).is_none() {
                return Ok(());
            }
            desired.clone()
        };
        self.save_desired(&snapshot)
    }

    async fn replace_desired(
        &self,
        desired: HashMap<ServiceId, DesiredState>,
    ) -> Result<(), BackgroundError> {
        {
            let mut current = self.inner.desired.write().await;
            *current = desired.clone();
        }
        self.save_desired(&desired)
    }

    pub async fn list(&self) -> Vec<ServiceSnapshot> {
        let now = now_ms();
        let services = self.inner.services.read().await;
        let mut snapshots: Vec<ServiceSnapshot> = services
            .values()
            .map(|handle| handle.snapshot_rx.borrow().clone().with_uptime_at(now))
            .collect();
        snapshots.sort_by(|a, b| a.meta.id.as_str().cmp(b.meta.id.as_str()));
        snapshots
    }

    pub async fn stop_all(&self) -> Vec<StopAllResult> {
        let ids: Vec<ServiceId> = {
            let services = self.inner.services.read().await;
            services.keys().cloned().collect()
        };
        self.stop_many(ids).await
    }

    /// Stops a specific set of services (used by scoped `stop_all`).
    pub async fn stop_many(&self, ids: Vec<ServiceId>) -> Vec<StopAllResult> {
        let mut set = JoinSet::new();
        for id in ids {
            let manager = self.clone();
            set.spawn(async move {
                let mut visiting = HashSet::new();
                let result = manager.stop_inner(id.as_str(), &mut visiting, false).await;
                (id, result)
            });
        }

        let mut results = Vec::new();
        while let Some(joined) = set.join_next().await {
            if let Ok((id, result)) = joined {
                results.push(StopAllResult {
                    id,
                    outcome: result.as_ref().ok().map(|result| result.outcome),
                    error: result.err(),
                });
            }
        }
        let _ = self.flush_desired().await;
        results.sort_by(|a, b| a.id.as_str().cmp(b.id.as_str()));
        results
    }

    pub async fn auto_start_all(
        &self,
    ) -> Vec<(
        ServiceId,
        Result<CommandResult<StartOutcome>, BackgroundError>,
    )> {
        let disabled = self.inner.disabled.read().await.clone();
        let desired = self.inner.desired.read().await.clone();
        let ids: Vec<ServiceId> = {
            let services = self.inner.services.read().await;
            services
                .iter()
                .filter(|(id, handle)| {
                    if disabled.contains(*id) || desired.get(*id) == Some(&DesiredState::Stopped) {
                        return false;
                    }
                    let snapshot = handle.snapshot_rx.borrow();
                    (snapshot.auto_start || desired.get(*id) == Some(&DesiredState::Running))
                        && snapshot.phase == ServicePhase::Stopped
                })
                .map(|(id, _)| id.clone())
                .collect()
        };

        let mut set = JoinSet::new();
        for id in ids {
            let manager = self.clone();
            set.spawn(async move {
                let mut visiting = HashSet::new();
                let result = manager.start_inner(id.as_str(), &mut visiting, false).await;
                (id, result)
            });
        }

        let mut results = Vec::new();
        while let Some(joined) = set.join_next().await {
            if let Ok(pair) = joined {
                results.push(pair);
            }
        }
        let _ = self.flush_desired().await;
        results.sort_by(|a, b| a.0.as_str().cmp(b.0.as_str()));
        results
    }

    pub async fn create(
        &self,
        id: ServiceId,
        kind: &str,
        config: serde_json::Value,
    ) -> Result<ServiceSnapshot, BackgroundError> {
        let factory = {
            let factories = self.inner.factories.read().await;
            factories.get(kind).cloned()
        }
        .ok_or_else(|| {
            BackgroundError::new(ErrorCode::UnknownKind, format!("unknown kind '{kind}'"))
                .with_service_id(id.clone())
        })?;

        if !factory.allows_dynamic_create() {
            return Err(BackgroundError::new(
                ErrorCode::DynamicCreateNotAllowed,
                format!("kind '{kind}' does not allow dynamic creation"),
            )
            .with_service_id(id));
        }

        let spec = factory.create(id.clone(), config)?;
        self.register_spec(spec, true).await?;
        self.status(id.as_str()).await
    }

    /// Replaces a service definition.
    ///
    /// The old instance is stopped first (or the call is rejected while
    /// dependents are active). If it was running before the reload, the new
    /// definition is started immediately. There is no automatic rollback: if
    /// the new definition fails to start, it remains registered in `Failed`.
    pub async fn reload(
        &self,
        id: &str,
        spec: ServiceSpec,
    ) -> Result<ServiceSnapshot, BackgroundError> {
        let service_id = ServiceId::new(id);
        if spec.service.meta().id != service_id {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                format!(
                    "replacement service id '{}' does not match '{id}'",
                    spec.service.meta().id
                ),
            )
            .with_service_id(service_id));
        }

        let (phase, dynamic, managed) = {
            let services = self.inner.services.read().await;
            let handle = services.get(&service_id).ok_or_else(|| {
                BackgroundError::new(ErrorCode::NotFound, format!("service '{id}' not found"))
                    .with_service_id(service_id.clone())
            })?;
            (
                handle.snapshot_rx.borrow().phase,
                handle.dynamic,
                handle.managed,
            )
        };

        if matches!(phase, ServicePhase::Starting | ServicePhase::Stopping) {
            return Err(BackgroundError::new(
                ErrorCode::Busy,
                format!("service '{id}' is busy ({phase:?})"),
            )
            .with_service_id(service_id));
        }

        let dependents = self.active_dependents(&service_id).await;
        if !dependents.is_empty() {
            let names = dependents
                .iter()
                .map(ServiceId::as_str)
                .collect::<Vec<_>>()
                .join(", ");
            return Err(BackgroundError::new(
                ErrorCode::Busy,
                format!("service has active dependents: {names}"),
            )
            .with_service_id(service_id));
        }

        let was_active = matches!(phase, ServicePhase::Running | ServicePhase::Restarting)
            && !self.is_disabled(&service_id).await;
        if was_active {
            self.stop(id).await?;
        }

        let handle = {
            let mut services = self.inner.services.write().await;
            services.remove(&service_id)
        };
        if let Some(handle) = handle {
            handle.actor.abort();
        }

        self.register_spec_inner(spec, dynamic, managed).await?;

        if was_active {
            self.start(id).await?;
        }

        self.status(id).await
    }

    /// Reconciles a managed service set (used by the config-file watcher).
    ///
    /// All specs are validated before any mutation. Services in `upserts` are
    /// stopped, replaced, and restarted if they were active; `removals` are
    /// stopped and discarded. Active dependents are stopped and restarted with
    /// their dependency. Static or dynamic (non-managed) services cannot be
    /// changed through this API.
    pub async fn apply_changes(
        &self,
        upserts: Vec<ServiceSpec>,
        removals: Vec<ServiceId>,
    ) -> Result<Vec<ServiceSnapshot>, BackgroundError> {
        let mut upsert_ids = HashSet::new();
        for spec in &upserts {
            let id = spec.service.meta().id.clone();
            if !upsert_ids.insert(id.clone()) {
                return Err(BackgroundError::new(
                    ErrorCode::DuplicateId,
                    format!("service '{id}' appears more than once in the applied config"),
                )
                .with_service_id(id));
            }
        }
        let removal_ids: HashSet<ServiceId> = removals.into_iter().collect();

        let disabled = self.inner.disabled.read().await.clone();
        let desired_before = self.inner.desired.read().await.clone();
        let (was_active, existing_ids, backups) = {
            let services = self.inner.services.read().await;

            for id in upsert_ids.iter().chain(removal_ids.iter()) {
                if let Some(handle) = services.get(id)
                    && !handle.managed
                {
                    return Err(BackgroundError::new(
                        ErrorCode::InvalidConfig,
                        format!("service '{id}' is not managed by a config file"),
                    )
                    .with_service_id(id.clone()));
                }
            }

            let available: HashSet<ServiceId> = services
                .keys()
                .filter(|id| !removal_ids.contains(*id))
                .cloned()
                .chain(upsert_ids.iter().cloned())
                .collect();
            for spec in &upserts {
                let id = spec.service.meta().id.clone();
                for dependency in &spec.depends_on {
                    if !available.contains(dependency) {
                        return Err(BackgroundError::new(
                            ErrorCode::InvalidConfig,
                            format!("service '{id}' depends on unknown service '{dependency}'"),
                        )
                        .with_service_id(id.clone()));
                    }
                }
            }

            for (id, handle) in services.iter() {
                if upsert_ids.contains(id) || removal_ids.contains(id) {
                    continue;
                }
                for dependency in &handle.depends_on {
                    if removal_ids.contains(dependency) {
                        return Err(BackgroundError::new(
                            ErrorCode::InvalidConfig,
                            format!(
                                "service '{id}' still depends on removed service '{dependency}'"
                            ),
                        )
                        .with_service_id(id.clone()));
                    }
                }
            }

            let active = services
                .iter()
                .filter(|(id, handle)| {
                    !disabled.contains(*id)
                        && matches!(
                            handle.snapshot_rx.borrow().phase,
                            ServicePhase::Starting
                                | ServicePhase::Running
                                | ServicePhase::Restarting
                        )
                })
                .map(|(id, _)| id.clone())
                .collect::<Vec<_>>();
            let backups = services
                .iter()
                .filter(|(id, _)| upsert_ids.contains(*id) || removal_ids.contains(*id))
                .map(|(_, handle)| ServiceBackup {
                    spec: handle.spec.clone(),
                    dynamic: handle.dynamic,
                    managed: handle.managed,
                })
                .collect::<Vec<_>>();
            (
                active,
                services.keys().cloned().collect::<HashSet<_>>(),
                backups,
            )
        };
        let transaction_ids: Vec<ServiceId> = upsert_ids
            .iter()
            .chain(removal_ids.iter())
            .cloned()
            .collect();

        let mut targets: Vec<ServiceId> = upsert_ids
            .iter()
            .chain(removal_ids.iter())
            .filter(|id| existing_ids.contains(*id))
            .cloned()
            .collect();
        targets.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        targets.dedup();
        let outcome: Result<Vec<ServiceSnapshot>, BackgroundError> = async {
            for id in &targets {
                self.stop(id.as_str()).await?;
            }

            for id in &removal_ids {
                if let Some(handle) = self.detach_handle(id).await {
                    handle.actor.abort();
                }
                if let Some(registry) = self.shared_registry().await {
                    registry.remove_service(id);
                }
                self.inner.typed.remove_service(id);
                self.inner.logs.clear(id);
                self.inner.history.clear(id);
                self.clear_disabled_state(id).await?;
                self.clear_desired_state(id).await?;
            }
            for id in &upsert_ids {
                if let Some(handle) = self.detach_handle(id).await {
                    handle.actor.abort();
                }
            }

            let mut new_auto_start = Vec::new();
            for spec in upserts {
                let id = spec.service.meta().id.clone();
                // An explicit stop is a durable user intent; editing the
                // config file must not silently override it, even when the
                // spec has `autoStart: true`.
                if spec.auto_start && desired_before.get(&id) != Some(&DesiredState::Stopped) {
                    new_auto_start.push(id.clone());
                }
                self.register_spec_inner(spec, false, true).await?;
            }

            let mut restart = was_active.clone();
            restart.extend(new_auto_start);
            restart.sort_by(|a, b| a.as_str().cmp(b.as_str()));
            restart.dedup();

            let mut first_error = None;
            for id in restart {
                if removal_ids.contains(&id) || disabled.contains(&id) {
                    continue;
                }
                if !self.service_exists(&id).await {
                    continue;
                }
                if let Err(error) = self.start(id.as_str()).await
                    && first_error.is_none()
                {
                    first_error = Some(error);
                }
            }
            if let Some(error) = first_error {
                return Err(error);
            }

            let mut snapshots = Vec::new();
            for id in upsert_ids {
                if let Ok(snapshot) = self.status(id.as_str()).await {
                    snapshots.push(snapshot);
                }
            }
            snapshots.sort_by(|a, b| a.meta.id.as_str().cmp(b.meta.id.as_str()));
            Ok(snapshots)
        }
        .await;

        match outcome {
            Ok(snapshots) => Ok(snapshots),
            Err(error) => {
                self.rollback_apply(
                    backups,
                    &was_active,
                    transaction_ids,
                    desired_before,
                    disabled,
                )
                .await;
                Err(error)
            }
        }
    }

    async fn rollback_apply(
        &self,
        backups: Vec<ServiceBackup>,
        was_active: &[ServiceId],
        transaction_ids: Vec<ServiceId>,
        desired_before: HashMap<ServiceId, DesiredState>,
        disabled_before: HashSet<ServiceId>,
    ) {
        for id in &transaction_ids {
            if self.service_exists(id).await {
                let _ = self.stop(id.as_str()).await;
            }
            if let Some(handle) = self.detach_handle(id).await {
                handle.actor.abort();
            }
            if let Some(registry) = self.shared_registry().await {
                registry.remove_service(id);
            }
            self.inner.typed.remove_service(id);
        }

        for backup in backups {
            let _ = self
                .register_spec_inner(backup.spec, backup.dynamic, backup.managed)
                .await;
        }

        let disabled_snapshot = disabled_before.clone();
        {
            let mut disabled = self.inner.disabled.write().await;
            *disabled = disabled_before;
        }
        let _ = self.save_disabled(&disabled_snapshot);
        let _ = self.replace_desired(desired_before).await;

        let mut active = was_active.to_vec();
        active.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        active.dedup();
        for id in active {
            if !self.service_exists(&id).await {
                continue;
            }
            let _ = self.start(id.as_str()).await;
        }
    }

    /// Builds a replacement spec from a registered factory and reloads it.
    pub async fn reload_from_factory(
        &self,
        id: ServiceId,
        kind: &str,
        config: serde_json::Value,
    ) -> Result<ServiceSnapshot, BackgroundError> {
        let factory = {
            let factories = self.inner.factories.read().await;
            factories.get(kind).cloned()
        }
        .ok_or_else(|| {
            BackgroundError::new(ErrorCode::UnknownKind, format!("unknown kind '{kind}'"))
                .with_service_id(id.clone())
        })?;

        let spec = factory.create(id.clone(), config)?;
        self.reload(id.as_str(), spec).await
    }

    pub async fn remove(&self, id: &str) -> Result<(), BackgroundError> {
        let service_id = ServiceId::new(id);
        let (dynamic, managed) = {
            let services = self.inner.services.read().await;
            services
                .get(&service_id)
                .map(|handle| (handle.dynamic, handle.managed))
                .ok_or_else(|| {
                    BackgroundError::new(ErrorCode::NotFound, format!("service '{id}' not found"))
                        .with_service_id(service_id.clone())
                })?
        };

        if !dynamic && !managed {
            return Err(BackgroundError::new(
                ErrorCode::NotRemovable,
                "only dynamic or config-managed services can be removed",
            )
            .with_service_id(service_id));
        }

        let dependents = self.active_dependents(&service_id).await;
        if !dependents.is_empty() {
            let names = dependents
                .iter()
                .map(ServiceId::as_str)
                .collect::<Vec<_>>()
                .join(", ");
            return Err(BackgroundError::new(
                ErrorCode::Busy,
                format!("service has active dependents: {names}"),
            )
            .with_service_id(service_id));
        }

        self.stop(id).await?;

        if let Some(handle) = self.detach_handle(&service_id).await {
            handle.actor.abort();
        }
        if let Some(registry) = self.shared_registry().await {
            registry.remove_service(&service_id);
        }
        self.inner.typed.remove_service(&service_id);
        self.inner.logs.clear(&service_id);
        self.inner.history.clear(&service_id);
        self.clear_disabled_state(&service_id).await?;
        self.clear_desired_state(&service_id).await?;
        Ok(())
    }

    pub async fn shutdown(&self) {
        self.inner.shutting_down.store(true, Ordering::SeqCst);
        let _ = self.stop_all().await;
        if let Some(registry) = self.shared_registry().await {
            registry.clear();
        }
        self.inner.typed.clear();
        let mut services = self.inner.services.write().await;
        for (_, handle) in services.drain() {
            handle.actor.abort();
        }
    }

    async fn service_exists(&self, id: &ServiceId) -> bool {
        self.inner.services.read().await.contains_key(id)
    }

    async fn detach_handle(&self, id: &ServiceId) -> Option<ServiceHandle> {
        self.inner.services.write().await.remove(id)
    }

    async fn clear_disabled_state(&self, id: &ServiceId) -> Result<(), BackgroundError> {
        let mut disabled = self.inner.disabled.write().await;
        if disabled.contains(id) {
            let mut prospective = disabled.clone();
            prospective.remove(id);
            self.save_disabled(&prospective)?;
            *disabled = prospective;
        }
        Ok(())
    }

    async fn ensure_registered(&self, id: &str) -> Result<ServiceId, BackgroundError> {
        let service_id = ServiceId::new(id);
        let services = self.inner.services.read().await;
        if services.contains_key(&service_id) {
            Ok(service_id)
        } else {
            Err(
                BackgroundError::new(ErrorCode::NotFound, format!("service '{id}' not found"))
                    .with_service_id(service_id),
            )
        }
    }

    async fn command_sender(&self, id: &str) -> Result<mpsc::Sender<Command>, BackgroundError> {
        let service_id = ServiceId::new(id);
        let services = self.inner.services.read().await;
        services
            .get(&service_id)
            .map(|handle| handle.cmd_tx.clone())
            .ok_or_else(|| {
                BackgroundError::new(ErrorCode::NotFound, format!("service '{id}' not found"))
                    .with_service_id(service_id)
            })
    }

    fn internal_error(&self, id: &str, message: &str) -> BackgroundError {
        BackgroundError::new(ErrorCode::Internal, message).with_service_id(ServiceId::new(id))
    }
}

fn disabled_error(id: &ServiceId) -> BackgroundError {
    BackgroundError::new(ErrorCode::Disabled, format!("service '{id}' is disabled"))
        .with_service_id(id.clone())
}

fn is_active(phase: ServicePhase) -> bool {
    matches!(
        phase,
        ServicePhase::Starting
            | ServicePhase::Running
            | ServicePhase::Stopping
            | ServicePhase::Restarting
    )
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
