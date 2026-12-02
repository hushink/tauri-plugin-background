use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use crate::core::discovery::ShareConfig;
use crate::core::error::{BackgroundError, ErrorCode};
use crate::core::future::BoxFuture;
use crate::core::health::HealthSpec;
use crate::core::policy::{BackoffPolicy, RestartPolicy, ShutdownPolicy};
use crate::core::preflight::PreflightCheck;
use crate::core::running::RunningService;
use crate::core::service::{Service, ServiceContext, ServiceId, ServiceMeta};

/// Everything the supervisor needs to manage one service.
#[derive(Clone)]
pub struct ServiceSpec {
    pub service: Arc<dyn Service>,
    /// Services that must be running before this service starts.
    pub depends_on: Vec<ServiceId>,
    /// Dependencies that must additionally report `healthy` before this
    /// service starts. Every entry must also be present in [`Self::depends_on`].
    pub healthy_dependencies: Vec<ServiceId>,
    /// Restart active dependents after this service restarts. Applies to both
    /// explicit `restart` commands and automatic crash recovery.
    pub restart_dependents: bool,
    /// Optional cross-process discovery contract.
    pub share: Option<ShareConfig>,
    /// Set by the supervisor when a shared registry is active; injected into
    /// child processes as `BACKGROUND_SERVICE_REGISTRY`.
    pub shared_registry_path: Option<PathBuf>,
    pub preflight: Vec<Arc<dyn PreflightCheck>>,
    pub preflight_check_timeout: Duration,
    pub preflight_timeout: Duration,
    pub start_timeout: Duration,
    pub health: Option<HealthSpec>,
    pub restart: RestartPolicy,
    pub backoff: BackoffPolicy,
    pub max_attempts: u32,
    pub reset_after: Duration,
    pub shutdown: ShutdownPolicy,
    pub auto_start: bool,
}

impl fmt::Debug for ServiceSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServiceSpec")
            .field("id", &self.service.meta().id)
            .field("kind", &self.service.meta().kind)
            .field("depends_on", &self.depends_on)
            .field("healthy_dependencies", &self.healthy_dependencies)
            .field("restart_dependents", &self.restart_dependents)
            .field("has_share", &self.share.is_some())
            .field("preflight_len", &self.preflight.len())
            .field("has_health", &self.health.is_some())
            .field("restart", &self.restart)
            .field("max_attempts", &self.max_attempts)
            .field("auto_start", &self.auto_start)
            .finish()
    }
}

impl ServiceSpec {
    pub fn new(service: Arc<dyn Service>) -> Self {
        Self {
            service,
            depends_on: Vec::new(),
            healthy_dependencies: Vec::new(),
            restart_dependents: true,
            share: None,
            shared_registry_path: None,
            preflight: Vec::new(),
            preflight_check_timeout: Duration::from_secs(5),
            preflight_timeout: Duration::from_secs(15),
            start_timeout: Duration::from_secs(15),
            health: None,
            restart: RestartPolicy::Never,
            backoff: BackoffPolicy::default(),
            max_attempts: 5,
            reset_after: Duration::from_secs(60),
            shutdown: ShutdownPolicy::default(),
            auto_start: false,
        }
    }

    pub fn with_dependencies(mut self, depends_on: Vec<ServiceId>) -> Self {
        self.depends_on = depends_on;
        self
    }

    /// Requires the given dependencies to report `healthy` before this
    /// service starts. Each id must also be listed in `depends_on`.
    pub fn with_healthy_dependencies(mut self, healthy_dependencies: Vec<ServiceId>) -> Self {
        self.healthy_dependencies = healthy_dependencies;
        self
    }

    /// Controls whether active dependents are restarted when this service
    /// restarts. Enabled by default.
    pub fn with_restart_dependents(mut self, restart_dependents: bool) -> Self {
        self.restart_dependents = restart_dependents;
        self
    }

    pub fn with_share(mut self, share: ShareConfig) -> Self {
        self.share = Some(share);
        self
    }

    pub fn with_preflight(mut self, check: Arc<dyn PreflightCheck>) -> Self {
        self.preflight.push(check);
        self
    }

    pub fn with_health(mut self, health: HealthSpec) -> Self {
        self.health = Some(health);
        self
    }

    pub fn with_start_timeout(mut self, start_timeout: Duration) -> Self {
        self.start_timeout = start_timeout;
        self
    }

    pub fn with_restart(mut self, restart: RestartPolicy) -> Self {
        self.restart = restart;
        self
    }

    pub fn with_backoff(mut self, backoff: BackoffPolicy) -> Self {
        self.backoff = backoff;
        self
    }

    pub fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = max_attempts;
        self
    }

    pub fn with_reset_after(mut self, reset_after: Duration) -> Self {
        self.reset_after = reset_after;
        self
    }

    pub fn with_shutdown(mut self, shutdown: ShutdownPolicy) -> Self {
        self.shutdown = shutdown;
        self
    }

    pub fn with_auto_start(mut self, auto_start: bool) -> Self {
        self.auto_start = auto_start;
        self
    }
}

type StartFn = Arc<
    dyn Fn(ServiceContext) -> BoxFuture<'static, Result<Box<dyn RunningService>, BackgroundError>>
        + Send
        + Sync,
>;

/// Builder for closure-backed services.
pub struct ServiceBuilder {
    meta: ServiceMeta,
    start: Option<StartFn>,
    depends_on: Vec<ServiceId>,
    healthy_dependencies: Vec<ServiceId>,
    restart_dependents: bool,
    share: Option<ShareConfig>,
    preflight: Vec<Arc<dyn PreflightCheck>>,
    start_timeout: Duration,
    health: Option<HealthSpec>,
    restart: RestartPolicy,
    backoff: BackoffPolicy,
    max_attempts: u32,
    reset_after: Duration,
    shutdown: ShutdownPolicy,
    auto_start: bool,
}

impl ServiceBuilder {
    pub fn new(meta: ServiceMeta) -> Self {
        Self {
            meta,
            start: None,
            depends_on: Vec::new(),
            healthy_dependencies: Vec::new(),
            restart_dependents: true,
            share: None,
            preflight: Vec::new(),
            start_timeout: Duration::from_secs(15),
            health: None,
            restart: RestartPolicy::Never,
            backoff: BackoffPolicy::default(),
            max_attempts: 5,
            reset_after: Duration::from_secs(60),
            shutdown: ShutdownPolicy::default(),
            auto_start: false,
        }
    }

    pub fn start<F, Fut>(mut self, start: F) -> Self
    where
        F: Fn(ServiceContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Box<dyn RunningService>, BackgroundError>> + Send + 'static,
    {
        self.start = Some(Arc::new(move |ctx| Box::pin(start(ctx))));
        self
    }

    pub fn dependencies(mut self, depends_on: Vec<ServiceId>) -> Self {
        self.depends_on = depends_on;
        self
    }

    /// Requires the given dependencies to report `healthy` before this
    /// service starts. Each id must also be listed in `dependencies`.
    pub fn healthy_dependencies(mut self, healthy_dependencies: Vec<ServiceId>) -> Self {
        self.healthy_dependencies = healthy_dependencies;
        self
    }

    /// Controls whether active dependents are restarted when this service
    /// restarts. Enabled by default.
    pub fn restart_dependents(mut self, restart_dependents: bool) -> Self {
        self.restart_dependents = restart_dependents;
        self
    }

    pub fn share(mut self, share: ShareConfig) -> Self {
        self.share = Some(share);
        self
    }

    pub fn preflight(mut self, check: Arc<dyn PreflightCheck>) -> Self {
        self.preflight.push(check);
        self
    }

    pub fn start_timeout(mut self, start_timeout: Duration) -> Self {
        self.start_timeout = start_timeout;
        self
    }

    pub fn health(mut self, health: HealthSpec) -> Self {
        self.health = Some(health);
        self
    }

    pub fn restart(mut self, restart: RestartPolicy) -> Self {
        self.restart = restart;
        self
    }

    pub fn backoff(mut self, backoff: BackoffPolicy) -> Self {
        self.backoff = backoff;
        self
    }

    pub fn max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = max_attempts;
        self
    }

    pub fn reset_after(mut self, reset_after: Duration) -> Self {
        self.reset_after = reset_after;
        self
    }

    pub fn shutdown(mut self, shutdown: ShutdownPolicy) -> Self {
        self.shutdown = shutdown;
        self
    }

    pub fn auto_start(mut self, auto_start: bool) -> Self {
        self.auto_start = auto_start;
        self
    }

    pub fn build(self) -> Result<ServiceSpec, BackgroundError> {
        let start = self.start.ok_or_else(|| {
            BackgroundError::new(
                ErrorCode::InvalidConfig,
                "ServiceBuilder requires a start closure",
            )
            .with_service_id(self.meta.id.clone())
        })?;

        let service = Arc::new(ClosureService {
            meta: self.meta,
            start,
        });

        Ok(ServiceSpec {
            service,
            depends_on: self.depends_on,
            healthy_dependencies: self.healthy_dependencies,
            restart_dependents: self.restart_dependents,
            share: self.share,
            shared_registry_path: None,
            preflight: self.preflight,
            preflight_check_timeout: Duration::from_secs(5),
            preflight_timeout: Duration::from_secs(15),
            start_timeout: self.start_timeout,
            health: self.health,
            restart: self.restart,
            backoff: self.backoff,
            max_attempts: self.max_attempts,
            reset_after: self.reset_after,
            shutdown: self.shutdown,
            auto_start: self.auto_start,
        })
    }
}

struct ClosureService {
    meta: ServiceMeta,
    start: StartFn,
}

#[async_trait]
impl Service for ClosureService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        (self.start)(ctx.clone()).await
    }
}
