use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::net::{TcpListener, TcpStream};

use crate::core::discovery::ShareConfig;
use crate::core::error::{BackgroundError, ErrorCode};
use crate::core::factory::ServiceFactory;
use crate::core::health::{HealthProbe, HealthReport, HealthSpec, HealthTiming};
use crate::core::policy::{BackoffPolicy, HealthPolicy, RestartPolicy, ShutdownPolicy};
use crate::core::preflight::preflight_fn;
use crate::core::running::RunningService;
use crate::core::service::{Service, ServiceContext, ServiceId, ServiceMeta};
use crate::core::spec::ServiceSpec;

/// Redaction settings applied to service log lines before storage and events.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LogRedactionConfig {
    /// Defaults to `true`. Set to `false` to store raw log lines.
    #[serde(default)]
    pub enabled: Option<bool>,
    /// Additional literal secrets replaced with `[REDACTED]`.
    #[serde(default)]
    pub patterns: Vec<String>,
}

impl LogRedactionConfig {
    pub fn is_enabled(&self) -> bool {
        self.enabled.unwrap_or(true)
    }
}

/// Configuration for the optional local control plane.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlConfig {
    /// Defaults to `true` when a `control` block is present.
    #[serde(default)]
    pub enabled: Option<bool>,
    /// Loopback listen address. Defaults to `127.0.0.1:0` (ephemeral port).
    #[serde(default)]
    pub bind: Option<String>,
    /// Discovery file entries older than this are considered stale.
    #[serde(default = "default_control_stale_after_ms")]
    #[cfg_attr(test, ts(type = "number"))]
    pub stale_after_ms: u64,
    /// How often the owner refreshes the control discovery file.
    #[serde(default = "default_control_heartbeat_ms")]
    #[cfg_attr(test, ts(type = "number"))]
    pub heartbeat_ms: u64,
}

impl Default for ControlConfig {
    fn default() -> Self {
        Self {
            enabled: None,
            bind: None,
            stale_after_ms: default_control_stale_after_ms(),
            heartbeat_ms: default_control_heartbeat_ms(),
        }
    }
}

impl ControlConfig {
    pub fn is_enabled(&self) -> bool {
        self.enabled.unwrap_or(true)
    }

    pub fn bind_addr(&self) -> Result<SocketAddr, BackgroundError> {
        let bind = self.bind.as_deref().unwrap_or("127.0.0.1:0");
        let addr: SocketAddr = bind.parse().map_err(|error| {
            BackgroundError::new(
                ErrorCode::InvalidConfig,
                format!("invalid control bind address '{bind}': {error}"),
            )
        })?;
        if !addr.ip().is_loopback() {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "control bind address must be a loopback address",
            ));
        }
        Ok(addr)
    }

    pub fn validate(&self) -> Result<(), BackgroundError> {
        self.bind_addr()?;
        if self.heartbeat_ms == 0 {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "control heartbeatMs must be greater than zero",
            ));
        }
        if self.stale_after_ms <= self.heartbeat_ms {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "control staleAfterMs must be greater than heartbeatMs",
            ));
        }
        Ok(())
    }
}

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct BackgroundConfig {
    #[serde(default = "default_max_concurrent_starts")]
    pub max_concurrent_starts: usize,
    /// Maximum number of registered services.
    #[serde(default = "default_max_services")]
    pub max_services: usize,
    #[serde(default = "default_shutdown_timeout_ms")]
    #[cfg_attr(test, ts(type = "number"))]
    pub shutdown_timeout_ms: u64,
    /// Per-service retained log lines.
    #[serde(default = "default_log_capacity")]
    pub log_capacity: usize,
    /// Per-service retained audit entries.
    #[serde(default = "default_history_capacity")]
    pub history_capacity: usize,
    /// Coalesce log lines into `background://log-batch` events. `0` keeps one
    /// `background://log` event per line.
    #[serde(default)]
    #[cfg_attr(test, ts(type = "number"))]
    pub log_batch_ms: u64,
    /// Maximum number of lines per `background://log-batch` event.
    #[serde(default = "default_log_batch_max")]
    pub log_batch_max: usize,
    /// Rotation threshold for a service log file. `0` disables rotation.
    #[serde(default = "default_log_max_file_bytes")]
    #[cfg_attr(test, ts(type = "number"))]
    pub log_max_file_bytes: u64,
    /// Optional directory for append-only JSON-lines log files. Relative paths
    /// are resolved under Tauri's app log directory.
    #[serde(default)]
    pub log_dir: Option<String>,
    /// Optional JSON file for persisted enable/disable state. Relative paths
    /// are resolved under Tauri's app config directory.
    #[serde(default)]
    pub state_file: Option<String>,
    /// Optional JSON file containing additional managed services. Relative
    /// paths are resolved under Tauri's app config directory and changes are
    /// applied at runtime.
    #[serde(default)]
    pub config_file: Option<String>,
    /// Poll interval for the config file watcher.
    #[serde(default = "default_config_watch_interval_ms")]
    #[cfg_attr(test, ts(type = "number"))]
    pub config_watch_interval_ms: u64,
    /// Optional path for the cross-process shared-service registry. If omitted
    /// but a service declares `share`, `<app data>/background-services.json` is
    /// used.
    #[serde(default)]
    pub shared_registry_path: Option<String>,
    /// Heartbeat interval for the shared registry file.
    #[serde(default = "default_shared_registry_heartbeat_ms")]
    #[cfg_attr(test, ts(type = "number"))]
    pub shared_registry_heartbeat_ms: u64,
    /// Optional local control server for other processes. Requires the
    /// `control` feature.
    #[serde(default)]
    pub control: Option<ControlConfig>,
    /// Secret redaction for service log lines. Enabled by default; set
    /// `enabled: false` to disable the built-in patterns.
    #[serde(default)]
    pub log_redaction: Option<LogRedactionConfig>,
    pub services: Vec<ServiceConfig>,
}

impl Default for BackgroundConfig {
    fn default() -> Self {
        Self {
            max_concurrent_starts: default_max_concurrent_starts(),
            max_services: default_max_services(),
            shutdown_timeout_ms: default_shutdown_timeout_ms(),
            log_capacity: default_log_capacity(),
            history_capacity: default_history_capacity(),
            log_batch_ms: 0,
            log_batch_max: default_log_batch_max(),
            log_max_file_bytes: default_log_max_file_bytes(),
            log_dir: None,
            state_file: None,
            config_file: None,
            config_watch_interval_ms: default_config_watch_interval_ms(),
            shared_registry_path: None,
            shared_registry_heartbeat_ms: default_shared_registry_heartbeat_ms(),
            control: None,
            log_redaction: None,
            services: Vec::new(),
        }
    }
}

impl BackgroundConfig {
    pub fn validate(&self) -> Result<(), BackgroundError> {
        if let Some(control) = &self.control {
            control.validate()?;
        }
        if self.max_concurrent_starts == 0 {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "maxConcurrentStarts must be greater than zero",
            ));
        }
        if self.max_services == 0 {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "maxServices must be greater than zero",
            ));
        }
        if self.shutdown_timeout_ms == 0 {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "shutdownTimeoutMs must be greater than zero",
            ));
        }
        if self.log_capacity == 0 {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "logCapacity must be greater than zero",
            ));
        }
        if self.history_capacity == 0 {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "historyCapacity must be greater than zero",
            ));
        }
        if self.log_batch_max == 0 {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "logBatchMax must be greater than zero",
            ));
        }
        if self.config_watch_interval_ms == 0 {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "configWatchIntervalMs must be greater than zero",
            ));
        }
        if self.shared_registry_heartbeat_ms == 0 {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "sharedRegistryHeartbeatMs must be greater than zero",
            ));
        }

        let mut seen = HashSet::new();
        for service in &self.services {
            if service.id.as_str().trim().is_empty() {
                return Err(BackgroundError::new(
                    ErrorCode::InvalidConfig,
                    "service id must not be empty",
                ));
            }
            if service.kind.trim().is_empty() {
                return Err(BackgroundError::new(
                    ErrorCode::InvalidConfig,
                    "service kind must not be empty",
                )
                .with_service_id(service.id.clone()));
            }
            if !seen.insert(service.id.clone()) {
                return Err(BackgroundError::new(
                    ErrorCode::DuplicateId,
                    format!("service '{}' is declared more than once", service.id),
                )
                .with_service_id(service.id.clone()));
            }
        }

        let mut share_aliases = HashSet::new();
        for service in &self.services {
            if let Some(share) = &service.share {
                if share.protocol.trim().is_empty() || share.endpoint.trim().is_empty() {
                    return Err(BackgroundError::new(
                        ErrorCode::InvalidConfig,
                        "share protocol and endpoint must not be empty",
                    )
                    .with_service_id(service.id.clone()));
                }
                let alias = share.alias(&service.id);
                if !share_aliases.insert(alias.clone()) {
                    return Err(BackgroundError::new(
                        ErrorCode::InvalidConfig,
                        format!("shared service alias '{alias}' is declared more than once"),
                    )
                    .with_service_id(service.id.clone()));
                }
            }
        }

        let by_id: HashMap<&ServiceId, &ServiceConfig> = self
            .services
            .iter()
            .map(|service| (&service.id, service))
            .collect();

        for service in &self.services {
            for dependency in &service.depends_on {
                if !by_id.contains_key(dependency) {
                    return Err(BackgroundError::new(
                        ErrorCode::InvalidConfig,
                        format!(
                            "service '{}' depends on unknown service '{dependency}'",
                            service.id
                        ),
                    )
                    .with_service_id(service.id.clone()));
                }
            }
            for dependency in &service.healthy_dependencies {
                if !by_id.contains_key(dependency) {
                    return Err(BackgroundError::new(
                        ErrorCode::InvalidConfig,
                        format!(
                            "service '{}' requires health from unknown service '{dependency}'",
                            service.id
                        ),
                    )
                    .with_service_id(service.id.clone()));
                }
            }
        }

        let mut visiting = HashSet::new();
        let mut visited = HashSet::new();
        for service in &self.services {
            visit_dependencies(&service.id, &by_id, &mut visiting, &mut visited)?;
        }

        Ok(())
    }
}

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceConfig {
    pub id: ServiceId,
    pub kind: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
    #[serde(default)]
    pub auto_start: Option<bool>,
    /// Service ids that must be running first. Dependencies are started
    /// recursively and stopped in reverse order.
    #[serde(default)]
    pub depends_on: Vec<ServiceId>,
    /// Dependencies that must report `healthy` before this service starts.
    /// Entries must also appear in `depends_on`.
    #[serde(default)]
    pub healthy_dependencies: Vec<ServiceId>,
    /// Whether active dependents restart when this service restarts. Defaults
    /// to `true` when omitted.
    #[serde(default)]
    pub restart_dependents: Option<bool>,
    /// Optional cross-process discovery contract.
    #[serde(default)]
    pub share: Option<ShareConfig>,
    #[serde(default)]
    #[cfg_attr(test, ts(type = "unknown"))]
    pub config: serde_json::Value,
    #[serde(default)]
    pub preflight: Option<PreflightConfig>,
    #[serde(default)]
    pub health: Option<HealthConfig>,
    #[serde(default)]
    pub restart: Option<RestartConfig>,
    #[serde(default)]
    pub shutdown: Option<ShutdownConfig>,
}

impl ServiceConfig {
    pub fn build_spec(
        &self,
        factory: &dyn ServiceFactory,
        resource_dir: Option<&Path>,
    ) -> Result<ServiceSpec, BackgroundError> {
        let mut spec = factory
            .create(self.id.clone(), self.config.clone())
            .map_err(|error| attach_id(error, &self.id))?;

        if spec.service.meta().id != self.id {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "factory returned a service with a mismatched id",
            )
            .with_service_id(self.id.clone()));
        }

        let original_meta = spec.service.meta().clone();
        let mut meta = original_meta.clone();
        if let Some(name) = &self.name {
            meta.name = name.clone();
        }
        if let Some(description) = &self.description {
            meta.description = Some(description.clone());
        }
        if let Some(tags) = &self.tags {
            meta.tags = tags.clone();
        }
        if meta != original_meta {
            spec.service = Arc::new(MetaOverrideService {
                inner: spec.service.clone(),
                meta,
            });
        }

        if let Some(preflight) = &self.preflight {
            let mut checks = Vec::with_capacity(preflight.checks.len());
            for check in &preflight.checks {
                checks.push(check.build(&self.id, resource_dir)?);
            }
            spec.preflight = checks;
            spec.preflight_timeout = Duration::from_millis(preflight.timeout_ms.max(1));
            spec.preflight_check_timeout = Duration::from_millis(preflight.check_timeout_ms.max(1));
        }

        if let Some(health) = &self.health {
            spec.health = health
                .build(&self.id)
                .map_err(|error| attach_id(error, &self.id))?;
        }

        if let Some(restart) = &self.restart {
            restart
                .apply(&mut spec)
                .map_err(|error| attach_id(error, &self.id))?;
        }

        if let Some(shutdown) = &self.shutdown {
            spec.shutdown = ShutdownPolicy {
                graceful_timeout: Duration::from_millis(shutdown.graceful_timeout_ms.max(1)),
                force_timeout: Duration::from_millis(shutdown.force_timeout_ms.max(1)),
            };
        }

        if spec.restart == RestartPolicy::OnUnhealthy && spec.health.is_none() {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "restart policy 'onUnhealthy' requires a health probe",
            )
            .with_service_id(self.id.clone()));
        }

        if !self.depends_on.is_empty() {
            spec.depends_on = self.depends_on.clone();
        }

        if !self.healthy_dependencies.is_empty() {
            spec.healthy_dependencies = self.healthy_dependencies.clone();
        }
        if let Some(dependency) = spec
            .healthy_dependencies
            .iter()
            .find(|dependency| !spec.depends_on.contains(dependency))
        {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                format!("health requirement '{dependency}' must also be listed in dependsOn"),
            )
            .with_service_id(self.id.clone()));
        }

        if let Some(restart_dependents) = self.restart_dependents {
            spec.restart_dependents = restart_dependents;
        }

        if let Some(share) = &self.share {
            if share.protocol.trim().is_empty() || share.endpoint.trim().is_empty() {
                return Err(BackgroundError::new(
                    ErrorCode::InvalidConfig,
                    "share protocol and endpoint must not be empty",
                )
                .with_service_id(self.id.clone()));
            }
            spec.share = Some(share.clone());
        }

        if let Some(auto_start) = self.auto_start {
            spec.auto_start = auto_start;
        }

        Ok(spec)
    }
}

fn visit_dependencies(
    id: &ServiceId,
    by_id: &HashMap<&ServiceId, &ServiceConfig>,
    visiting: &mut HashSet<ServiceId>,
    visited: &mut HashSet<ServiceId>,
) -> Result<(), BackgroundError> {
    if visited.contains(id) {
        return Ok(());
    }
    if !visiting.insert(id.clone()) {
        return Err(BackgroundError::new(
            ErrorCode::InvalidConfig,
            format!("service dependency cycle detected at '{id}'"),
        )
        .with_service_id(id.clone()));
    }

    if let Some(service) = by_id.get(id) {
        for dependency in &service.depends_on {
            visit_dependencies(dependency, by_id, visiting, visited)?;
        }
    }

    visiting.remove(id);
    visited.insert(id.clone());
    Ok(())
}

/// JSON document accepted by the watched `configFile`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ServiceFileConfig {
    pub services: Vec<ServiceConfig>,
}

impl ServiceFileConfig {
    pub fn validate(&self) -> Result<(), BackgroundError> {
        let mut seen = HashSet::new();
        let mut share_aliases = HashSet::new();
        for service in &self.services {
            if service.id.as_str().trim().is_empty() {
                return Err(BackgroundError::new(
                    ErrorCode::InvalidConfig,
                    "service id must not be empty",
                ));
            }
            if service.kind.trim().is_empty() {
                return Err(BackgroundError::new(
                    ErrorCode::InvalidConfig,
                    "service kind must not be empty",
                )
                .with_service_id(service.id.clone()));
            }
            if !seen.insert(service.id.clone()) {
                return Err(BackgroundError::new(
                    ErrorCode::DuplicateId,
                    format!("service '{}' is declared more than once", service.id),
                )
                .with_service_id(service.id.clone()));
            }
            if let Some(share) = &service.share {
                if share.protocol.trim().is_empty() || share.endpoint.trim().is_empty() {
                    return Err(BackgroundError::new(
                        ErrorCode::InvalidConfig,
                        "share protocol and endpoint must not be empty",
                    )
                    .with_service_id(service.id.clone()));
                }
                let alias = share.alias(&service.id);
                if !share_aliases.insert(alias.clone()) {
                    return Err(BackgroundError::new(
                        ErrorCode::InvalidConfig,
                        format!("shared service alias '{alias}' is declared more than once"),
                    )
                    .with_service_id(service.id.clone()));
                }
            }
        }
        Ok(())
    }
}

struct MetaOverrideService {
    inner: Arc<dyn Service>,
    meta: ServiceMeta,
}

#[async_trait]
impl Service for MetaOverrideService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        self.inner.start(ctx).await
    }
}

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreflightConfig {
    #[serde(default = "default_preflight_timeout_ms")]
    #[cfg_attr(test, ts(type = "number"))]
    pub timeout_ms: u64,
    #[serde(default = "default_preflight_check_timeout_ms")]
    #[cfg_attr(test, ts(type = "number"))]
    pub check_timeout_ms: u64,
    #[serde(default)]
    pub checks: Vec<PreflightCheckConfig>,
}

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
#[non_exhaustive]
pub enum PreflightCheckConfig {
    FileExists {
        path: String,
    },
    DirExists {
        path: String,
    },
    Env {
        name: String,
        #[serde(default)]
        value: Option<String>,
    },
    PortFree {
        #[serde(default = "default_host")]
        host: String,
        port: u16,
    },
    CommandAvailable {
        program: String,
    },
}

impl PreflightCheckConfig {
    fn build(
        &self,
        id: &ServiceId,
        resource_dir: Option<&Path>,
    ) -> Result<Arc<dyn crate::core::preflight::PreflightCheck>, BackgroundError> {
        match self {
            Self::FileExists { path } => {
                let mut resolved = PathBuf::from(path);
                if !resolved.is_absolute()
                    && let Some(base) = resource_dir
                {
                    resolved = base.join(resolved);
                }
                let service_id = id.clone();
                let display = resolved.display().to_string();
                Ok(Arc::new(preflight_fn(
                    format!("fileExists:{display}"),
                    move |_ctx| {
                        let path = resolved.clone();
                        let service_id = service_id.clone();
                        async move {
                            if path.is_file() {
                                Ok(())
                            } else {
                                Err(BackgroundError::new(
                                    ErrorCode::PrecheckFailed,
                                    format!("file not found: {}", path.display()),
                                )
                                .with_service_id(service_id))
                            }
                        }
                    },
                )))
            }
            Self::DirExists { path } => {
                let mut resolved = PathBuf::from(path);
                if !resolved.is_absolute()
                    && let Some(base) = resource_dir
                {
                    resolved = base.join(resolved);
                }
                let service_id = id.clone();
                let display = resolved.display().to_string();
                Ok(Arc::new(preflight_fn(
                    format!("dirExists:{display}"),
                    move |_ctx| {
                        let path = resolved.clone();
                        let service_id = service_id.clone();
                        async move {
                            if path.is_dir() {
                                Ok(())
                            } else {
                                Err(BackgroundError::new(
                                    ErrorCode::PrecheckFailed,
                                    format!("directory not found: {}", path.display()),
                                )
                                .with_service_id(service_id))
                            }
                        }
                    },
                )))
            }
            Self::Env { name, value } => {
                let name = name.clone();
                let expected = value.clone();
                let service_id = id.clone();
                Ok(Arc::new(preflight_fn(format!("env:{name}"), move |_ctx| {
                    let name = name.clone();
                    let expected = expected.clone();
                    let service_id = service_id.clone();
                    async move {
                        match std::env::var(&name) {
                            Ok(actual) => {
                                if expected.as_ref().is_none_or(|expected| expected == &actual) {
                                    Ok(())
                                } else {
                                    Err(BackgroundError::new(
                                        ErrorCode::PrecheckFailed,
                                        format!(
                                            "environment variable '{name}' has an unexpected value"
                                        ),
                                    )
                                    .with_service_id(service_id))
                                }
                            }
                            Err(_) => Err(BackgroundError::new(
                                ErrorCode::PrecheckFailed,
                                format!("environment variable '{name}' is not set"),
                            )
                            .with_service_id(service_id)),
                        }
                    }
                })))
            }
            Self::PortFree { host, port } => {
                let host = host.clone();
                let port = *port;
                let service_id = id.clone();
                Ok(Arc::new(preflight_fn(
                    format!("portFree:{host}:{port}"),
                    move |_ctx| {
                        let host = host.clone();
                        let service_id = service_id.clone();
                        async move {
                            match TcpListener::bind((host.as_str(), port)).await {
                                Ok(listener) => {
                                    drop(listener);
                                    Ok(())
                                }
                                Err(error) => Err(BackgroundError::new(
                                    ErrorCode::PrecheckFailed,
                                    format!("port {host}:{port} is not available: {error}"),
                                )
                                .with_service_id(service_id)),
                            }
                        }
                    },
                )))
            }
            Self::CommandAvailable { program } => {
                let program = program.clone();
                let service_id = id.clone();
                Ok(Arc::new(preflight_fn(
                    format!("commandAvailable:{program}"),
                    move |_ctx| {
                        let program = program.clone();
                        let service_id = service_id.clone();
                        async move {
                            if command_available(&program) {
                                Ok(())
                            } else {
                                Err(BackgroundError::new(
                                    ErrorCode::PrecheckFailed,
                                    format!("command not found or not executable: {program}"),
                                )
                                .with_service_id(service_id))
                            }
                        }
                    },
                )))
            }
        }
    }
}

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HealthConfig {
    #[serde(default)]
    pub probe: Option<HealthProbeConfig>,
    /// Optional probe that gates startup. Defaults to `probe`.
    #[serde(default)]
    pub startup_probe: Option<HealthProbeConfig>,
    /// Optional probe that gates dependents. When omitted, readiness follows
    /// liveness.
    #[serde(default)]
    pub readiness_probe: Option<HealthProbeConfig>,
    #[serde(default = "default_startup_timeout_ms")]
    #[cfg_attr(test, ts(type = "number"))]
    pub startup_timeout_ms: u64,
    #[serde(default = "default_startup_interval_ms")]
    #[cfg_attr(test, ts(type = "number"))]
    pub startup_interval_ms: u64,
    #[serde(default = "default_interval_ms")]
    #[cfg_attr(test, ts(type = "number"))]
    pub interval_ms: u64,
    #[serde(default = "default_timeout_ms")]
    #[cfg_attr(test, ts(type = "number"))]
    pub timeout_ms: u64,
    #[serde(default = "default_failure_threshold")]
    pub failure_threshold: u32,
    #[serde(default = "default_success_threshold")]
    pub success_threshold: u32,
}

impl HealthConfig {
    fn build(&self, id: &ServiceId) -> Result<Option<HealthSpec>, BackgroundError> {
        let has_extra_probes = self.startup_probe.is_some() || self.readiness_probe.is_some();
        let Some(probe_config) = &self.probe else {
            if has_extra_probes {
                return Err(BackgroundError::new(
                    ErrorCode::InvalidConfig,
                    "health.probe is required when startupProbe or readinessProbe is set",
                )
                .with_service_id(id.clone()));
            }
            return Ok(None);
        };
        let Some(probe) = probe_config.build(id)? else {
            if has_extra_probes {
                return Err(BackgroundError::new(
                    ErrorCode::InvalidConfig,
                    "health.probe must be a real probe when startupProbe or readinessProbe is set",
                )
                .with_service_id(id.clone()));
            }
            return Ok(None);
        };

        if self.failure_threshold == 0 {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "failureThreshold must be greater than zero",
            )
            .with_service_id(id.clone()));
        }
        if self.success_threshold == 0 {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "successThreshold must be greater than zero",
            )
            .with_service_id(id.clone()));
        }

        let mut health = HealthSpec::new(probe);
        health.policy = HealthPolicy {
            failure_threshold: self.failure_threshold,
            success_threshold: self.success_threshold,
        };
        health.timing = HealthTiming {
            startup_timeout: Duration::from_millis(self.startup_timeout_ms.max(1)),
            startup_interval: Duration::from_millis(self.startup_interval_ms.max(1)),
            interval: Duration::from_millis(self.interval_ms.max(1)),
            timeout: Duration::from_millis(self.timeout_ms.max(1)),
        };

        if let Some(config) = &self.startup_probe {
            let Some(probe) = config.build(id)? else {
                return Err(BackgroundError::new(
                    ErrorCode::InvalidConfig,
                    "startupProbe must be a real probe",
                )
                .with_service_id(id.clone()));
            };
            health = health.with_startup_probe(probe);
        }
        if let Some(config) = &self.readiness_probe {
            let Some(probe) = config.build(id)? else {
                return Err(BackgroundError::new(
                    ErrorCode::InvalidConfig,
                    "readinessProbe must be a real probe",
                )
                .with_service_id(id.clone()));
            };
            health = health.with_readiness_probe(probe);
        }

        Ok(Some(health))
    }
}

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
#[non_exhaustive]
pub enum HealthProbeConfig {
    ProcessAlive,
    Tcp {
        #[serde(default = "default_host")]
        host: String,
        port: u16,
    },
    Http {
        url: String,
        #[serde(default = "default_expected_status", rename = "expectedStatus")]
        expected_status: u16,
        #[serde(default)]
        headers: HashMap<String, String>,
        #[serde(default = "default_timeout_ms", rename = "timeoutMs")]
        #[cfg_attr(test, ts(type = "number"))]
        timeout_ms: u64,
    },
    Grpc {
        url: String,
        #[serde(default)]
        service: Option<String>,
        #[serde(default = "default_timeout_ms", rename = "timeoutMs")]
        #[cfg_attr(test, ts(type = "number"))]
        timeout_ms: u64,
    },
    None,
}

impl HealthProbeConfig {
    fn build(&self, id: &ServiceId) -> Result<Option<Arc<dyn HealthProbe>>, BackgroundError> {
        match self {
            Self::ProcessAlive => Ok(Some(Arc::new(crate::core::health::health_probe_fn(
                "processAlive",
                |ctx| async move {
                    if ctx.running.alive {
                        HealthReport::healthy(now_ms())
                    } else {
                        HealthReport::unhealthy("process is not alive", now_ms())
                    }
                },
            )))),
            Self::Tcp { host, port } => {
                let host = host.clone();
                let port = *port;
                Ok(Some(Arc::new(crate::core::health::health_probe_fn(
                    format!("tcp:{host}:{port}"),
                    move |_ctx| {
                        let host = host.clone();
                        async move {
                            match TcpStream::connect((host.as_str(), port)).await {
                                Ok(stream) => {
                                    drop(stream);
                                    HealthReport::healthy(now_ms())
                                }
                                Err(error) => HealthReport::unhealthy(
                                    format!("tcp connect failed: {error}"),
                                    now_ms(),
                                ),
                            }
                        }
                    },
                ))))
            }
            Self::Http {
                url,
                expected_status,
                headers,
                timeout_ms,
            } => build_http_probe(id, url, *expected_status, headers, *timeout_ms),
            Self::Grpc {
                url,
                service,
                timeout_ms,
            } => build_grpc_probe(id, url, service.as_deref(), *timeout_ms),
            Self::None => Ok(None),
        }
    }
}

#[cfg(not(feature = "http-probe"))]
fn build_http_probe(
    id: &ServiceId,
    _url: &str,
    _expected_status: u16,
    _headers: &HashMap<String, String>,
    _timeout_ms: u64,
) -> Result<Option<Arc<dyn HealthProbe>>, BackgroundError> {
    Err(BackgroundError::new(
        ErrorCode::InvalidConfig,
        "http health probe requires the 'http-probe' feature",
    )
    .with_service_id(id.clone()))
}

#[cfg(feature = "http-probe")]
fn build_http_probe(
    id: &ServiceId,
    url: &str,
    expected_status: u16,
    headers: &HashMap<String, String>,
    timeout_ms: u64,
) -> Result<Option<Arc<dyn HealthProbe>>, BackgroundError> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_millis(timeout_ms.max(1)))
        .build()
        .map_err(|error| {
            BackgroundError::new(
                ErrorCode::InvalidConfig,
                format!("failed to build HTTP probe client: {error}"),
            )
            .with_service_id(id.clone())
        })?;

    let url = url.to_string();
    let headers = headers.clone();

    Ok(Some(Arc::new(crate::core::health::health_probe_fn(
        format!("http:{url}"),
        move |_ctx| {
            let client = client.clone();
            let url = url.clone();
            let headers = headers.clone();
            async move {
                let mut request = client.get(&url);
                for (key, value) in &headers {
                    request = request.header(key.as_str(), value.as_str());
                }

                match request.send().await {
                    Ok(response) => {
                        let status = response.status().as_u16();
                        if status == expected_status {
                            HealthReport::healthy(now_ms())
                        } else {
                            HealthReport::unhealthy(
                                format!("unexpected HTTP status {status}"),
                                now_ms(),
                            )
                        }
                    }
                    Err(error) => {
                        HealthReport::unhealthy(format!("HTTP probe failed: {error}"), now_ms())
                    }
                }
            }
        },
    ))))
}

#[cfg(not(feature = "grpc-probe"))]
fn build_grpc_probe(
    id: &ServiceId,
    _url: &str,
    _service: Option<&str>,
    _timeout_ms: u64,
) -> Result<Option<Arc<dyn HealthProbe>>, BackgroundError> {
    Err(BackgroundError::new(
        ErrorCode::InvalidConfig,
        "grpc health probe requires the 'grpc-probe' feature",
    )
    .with_service_id(id.clone()))
}

#[cfg(feature = "grpc-probe")]
#[derive(Clone, PartialEq, prost::Message)]
struct GrpcHealthCheckRequest {
    #[prost(string, tag = "1")]
    service: String,
}

#[cfg(feature = "grpc-probe")]
#[derive(Clone, PartialEq, prost::Message)]
struct GrpcHealthCheckResponse {
    #[prost(enumeration = "GrpcServingStatus", tag = "1")]
    status: i32,
}

#[cfg(feature = "grpc-probe")]
#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
enum GrpcServingStatus {
    Unknown = 0,
    Serving = 1,
    NotServing = 2,
    ServiceUnknown = 3,
}

#[cfg(feature = "grpc-probe")]
fn build_grpc_probe(
    id: &ServiceId,
    url: &str,
    service: Option<&str>,
    timeout_ms: u64,
) -> Result<Option<Arc<dyn HealthProbe>>, BackgroundError> {
    let endpoint = tonic::transport::Endpoint::from_shared(url.to_string()).map_err(|error| {
        BackgroundError::new(
            ErrorCode::InvalidConfig,
            format!("invalid gRPC endpoint '{url}': {error}"),
        )
        .with_service_id(id.clone())
    })?;
    let timeout = Duration::from_millis(timeout_ms.max(1));
    let channel = endpoint.timeout(timeout).connect_lazy();
    let service_name = service.unwrap_or_default().to_string();
    let display = url.to_string();

    Ok(Some(Arc::new(crate::core::health::health_probe_fn(
        format!("grpc:{url}"),
        move |_ctx| {
            let channel = channel.clone();
            let service_name = service_name.clone();
            let display = display.clone();
            async move {
                let checked_at = now_ms();
                let mut grpc = tonic::client::Grpc::new(channel);
                if let Err(error) = grpc.ready().await {
                    return HealthReport::unhealthy(
                        format!("gRPC channel not ready for {display}: {error}"),
                        checked_at,
                    );
                }

                let path = http::uri::PathAndQuery::from_static("/grpc.health.v1.Health/Check");
                let codec = tonic_prost::ProstCodec::<
                    GrpcHealthCheckRequest,
                    GrpcHealthCheckResponse,
                >::default();
                let request = tonic::Request::new(GrpcHealthCheckRequest {
                    service: service_name,
                });

                match tokio::time::timeout(timeout, grpc.unary(request, path, codec)).await {
                    Ok(Ok(response)) => {
                        match GrpcServingStatus::try_from(response.into_inner().status) {
                            Ok(GrpcServingStatus::Serving) => HealthReport::healthy(checked_at),
                            Ok(status) => HealthReport::unhealthy(
                                format!("gRPC health status {status:?}"),
                                checked_at,
                            ),
                            Err(_) => {
                                HealthReport::unhealthy("unknown gRPC health status", checked_at)
                            }
                        }
                    }
                    Ok(Err(status)) => HealthReport::unhealthy(
                        format!("gRPC health RPC failed for {display}: {status}"),
                        checked_at,
                    ),
                    Err(_) => HealthReport::unhealthy(
                        format!("gRPC health check timed out for {display}"),
                        checked_at,
                    ),
                }
            }
        },
    ))))
}

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestartConfig {
    #[serde(default = "default_restart_policy")]
    pub policy: RestartPolicy,
    #[serde(default = "default_initial_delay_ms")]
    #[cfg_attr(test, ts(type = "number"))]
    pub initial_delay_ms: u64,
    #[serde(default = "default_multiplier")]
    pub multiplier: f64,
    #[serde(default = "default_max_delay_ms")]
    #[cfg_attr(test, ts(type = "number"))]
    pub max_delay_ms: u64,
    #[serde(default = "default_jitter")]
    pub jitter: f64,
    #[serde(default = "default_max_attempts")]
    pub max_attempts: u32,
    #[serde(default = "default_reset_after_ms")]
    #[cfg_attr(test, ts(type = "number"))]
    pub reset_after_ms: u64,
}

impl RestartConfig {
    fn apply(&self, spec: &mut ServiceSpec) -> Result<(), BackgroundError> {
        if !self.multiplier.is_finite() || self.multiplier < 1.0 {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "restart multiplier must be finite and >= 1",
            ));
        }
        if !(0.0..=1.0).contains(&self.jitter) {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "restart jitter must be between 0 and 1",
            ));
        }
        if self.max_attempts == 0 {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "restart maxAttempts must be greater than zero",
            ));
        }

        spec.restart = self.policy;
        spec.backoff = BackoffPolicy {
            initial: Duration::from_millis(self.initial_delay_ms.max(1)),
            multiplier: self.multiplier,
            max: Duration::from_millis(self.max_delay_ms.max(1)),
            jitter: self.jitter,
        };
        spec.max_attempts = self.max_attempts;
        spec.reset_after = Duration::from_millis(self.reset_after_ms.max(1));
        Ok(())
    }
}

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShutdownConfig {
    #[serde(default = "default_graceful_timeout_ms")]
    #[cfg_attr(test, ts(type = "number"))]
    pub graceful_timeout_ms: u64,
    #[serde(default = "default_force_timeout_ms")]
    #[cfg_attr(test, ts(type = "number"))]
    pub force_timeout_ms: u64,
}

fn attach_id(mut error: BackgroundError, id: &ServiceId) -> BackgroundError {
    if error.service_id.is_none() {
        error.service_id = Some(id.clone());
    }
    error
}

fn command_available(program: &str) -> bool {
    let path = Path::new(program);
    if path.is_absolute() || path.components().count() > 1 {
        return path.is_file();
    }

    let Some(paths) = std::env::var_os("PATH") else {
        return false;
    };

    for dir in std::env::split_paths(&paths) {
        if dir.join(program).is_file() {
            return true;
        }
        #[cfg(windows)]
        {
            for extension in ["exe", "cmd", "bat", "com"] {
                if dir.join(format!("{program}.{extension}")).is_file() {
                    return true;
                }
            }
        }
    }
    false
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn default_max_concurrent_starts() -> usize {
    8
}

fn default_max_services() -> usize {
    1_024
}

fn default_shutdown_timeout_ms() -> u64 {
    10_000
}

fn default_log_capacity() -> usize {
    500
}

fn default_history_capacity() -> usize {
    200
}

fn default_log_batch_max() -> usize {
    256
}

fn default_log_max_file_bytes() -> u64 {
    crate::core::logs::DEFAULT_MAX_LOG_FILE_BYTES
}

fn default_config_watch_interval_ms() -> u64 {
    1_000
}

fn default_shared_registry_heartbeat_ms() -> u64 {
    5_000
}

fn default_control_stale_after_ms() -> u64 {
    30_000
}

fn default_control_heartbeat_ms() -> u64 {
    5_000
}

fn default_preflight_timeout_ms() -> u64 {
    15_000
}

fn default_preflight_check_timeout_ms() -> u64 {
    5_000
}

fn default_host() -> String {
    "127.0.0.1".into()
}

fn default_startup_timeout_ms() -> u64 {
    30_000
}

fn default_startup_interval_ms() -> u64 {
    1_000
}

fn default_interval_ms() -> u64 {
    10_000
}

fn default_timeout_ms() -> u64 {
    3_000
}

fn default_expected_status() -> u16 {
    200
}

fn default_failure_threshold() -> u32 {
    3
}

fn default_success_threshold() -> u32 {
    1
}

fn default_restart_policy() -> RestartPolicy {
    RestartPolicy::Never
}

fn default_initial_delay_ms() -> u64 {
    500
}

fn default_multiplier() -> f64 {
    2.0
}

fn default_max_delay_ms() -> u64 {
    30_000
}

fn default_jitter() -> f64 {
    0.2
}

fn default_max_attempts() -> u32 {
    5
}

fn default_reset_after_ms() -> u64 {
    60_000
}

fn default_graceful_timeout_ms() -> u64 {
    5_000
}

fn default_force_timeout_ms() -> u64 {
    2_000
}
