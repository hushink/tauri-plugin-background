use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tauri::plugin::{Builder, TauriPlugin};
use tauri::{AppHandle, Manager, RunEvent, Runtime};

use crate::core::config::{BackgroundConfig, ServiceConfig, ServiceFileConfig};
use crate::core::discovery::SharedRegistry;
use crate::core::error::{BackgroundError, ErrorCode};
use crate::core::events::EventSink;
use crate::core::factory::ServiceFactory;
use crate::core::history::HistoryBuffer;
use crate::core::logs::LogBuffer;
use crate::core::manager::{ManagerConfig, ServiceManager};
use crate::core::service::ServiceId;
use crate::core::spec::ServiceSpec;
use crate::core::state_store::{FileStateStore, StatePersistence};

mod commands;
mod events;
mod ext;
mod scope;

pub use ext::{Background, BackgroundExt, TypedService};

type FactoryRegistrar<R> =
    Box<dyn FnOnce(&AppHandle<R>) -> Arc<dyn ServiceFactory> + Send + 'static>;
type ServiceRegistrar<R> = Box<dyn FnOnce(&AppHandle<R>) -> ServiceSpec + Send + 'static>;

/// Builder for the background service plugin.
pub struct BackgroundBuilder<R: Runtime> {
    factories: Vec<FactoryRegistrar<R>>,
    services: Vec<ServiceRegistrar<R>>,
}

impl<R: Runtime> Default for BackgroundBuilder<R> {
    fn default() -> Self {
        Self::new()
    }
}

impl<R: Runtime> BackgroundBuilder<R> {
    pub fn new() -> Self {
        Self {
            factories: Vec::new(),
            services: Vec::new(),
        }
    }

    /// Register a typed factory. The closure runs during plugin setup, so it
    /// can capture `AppHandle` (path resolution, app state, etc.).
    pub fn register_factory<F>(mut self, factory: F) -> Self
    where
        F: FnOnce(&AppHandle<R>) -> Arc<dyn ServiceFactory> + Send + 'static,
    {
        self.factories.push(Box::new(factory));
        self
    }

    /// Register a fully code-defined service.
    pub fn register_service<F>(mut self, service: F) -> Self
    where
        F: FnOnce(&AppHandle<R>) -> ServiceSpec + Send + 'static,
    {
        self.services.push(Box::new(service));
        self
    }

    pub fn build(self) -> TauriPlugin<R, Option<BackgroundConfig>> {
        let BackgroundBuilder {
            factories,
            services,
        } = self;
        let exiting = Arc::new(AtomicBool::new(false));

        Builder::<R, Option<BackgroundConfig>>::new("background")
            .invoke_handler(tauri::generate_handler![
                commands::start,
                commands::stop,
                commands::restart,
                commands::kill,
                commands::status,
                commands::readiness,
                commands::list,
                commands::stop_all,
                commands::create,
                commands::remove,
                commands::reload,
                commands::logs,
                commands::clear_logs,
                commands::metrics,
                commands::history,
                commands::clear_history,
                commands::reload_config,
                commands::enable,
                commands::disable,
                commands::state,
                commands::states,
                commands::shared_services,
                commands::shared_service,
            ])
            .setup(move |app, api| {
                let config = api.config().clone().unwrap_or_default();
                config.validate().map_err(boxed)?;
                let control_enabled = config
                    .control
                    .as_ref()
                    .is_some_and(|control| control.is_enabled());
                #[cfg(not(feature = "control"))]
                if control_enabled {
                    return Err(boxed(BackgroundError::new(
                        ErrorCode::InvalidConfig,
                        "control is configured but the 'control' feature is not enabled",
                    )));
                }

                let log_dir = config.log_dir.as_deref().map(|configured| {
                    let path = PathBuf::from(configured);
                    if path.is_absolute() {
                        path
                    } else {
                        app.path()
                            .app_log_dir()
                            .map(|base| base.join(&path))
                            .unwrap_or(path)
                    }
                });

                let logs = Arc::new(match log_dir {
                    Some(dir) => {
                        LogBuffer::with_file_options(
                            config.log_capacity,
                            &dir,
                            config.log_max_file_bytes,
                        )
                        .map_err(|error| {
                            boxed(BackgroundError::new(
                                ErrorCode::InvalidConfig,
                                format!(
                                    "failed to initialize log directory '{}': {error}",
                                    dir.display()
                                ),
                            ))
                        })?
                    }
                    None => LogBuffer::new(config.log_capacity),
                });

                let history = Arc::new(HistoryBuffer::new(config.history_capacity));
                let redactor = Arc::new(crate::core::redact::Redactor::from_config(
                    config.log_redaction.as_ref(),
                ));
                let events: Arc<dyn EventSink> = Arc::new(events::RecordingEventSink::new(
                    app.clone(),
                    logs.clone(),
                    history.clone(),
                    redactor,
                    config.log_batch_ms,
                    config.log_batch_max,
                ));

                let state_persistence: Option<Arc<dyn StatePersistence>> =
                    config.state_file.as_deref().map(|configured| {
                        let path = PathBuf::from(configured);
                        let path = if path.is_absolute() {
                            path
                        } else {
                            app.path()
                                .app_config_dir()
                                .map(|base| base.join(&path))
                                .unwrap_or(path)
                        };
                        Arc::new(FileStateStore::new(path)) as Arc<dyn StatePersistence>
                    });

                let manager = ServiceManager::new_with_observability_and_state(
                    events,
                    ManagerConfig {
                        max_concurrent_starts: config.max_concurrent_starts,
                        max_services: config.max_services,
                        shutdown_timeout: Duration::from_millis(config.shutdown_timeout_ms),
                        ..ManagerConfig::default()
                    },
                    logs,
                    history,
                    state_persistence,
                )
                .map_err(boxed)?;

                for factory in factories {
                    let factory = factory(app);
                    tauri::async_runtime::block_on(manager.register_factory(factory))
                        .map_err(boxed)?;
                }

                #[cfg(feature = "process")]
                {
                    let process_factory_registered =
                        tauri::async_runtime::block_on(manager.factory("process")).is_some();
                    if !process_factory_registered {
                        let factory =
                            Arc::new(crate::adapters::process::ProcessFactory::new(app.clone()));
                        tauri::async_runtime::block_on(manager.register_factory(factory))
                            .map_err(boxed)?;
                    }
                }

                #[cfg(feature = "observe")]
                {
                    let observe_factory_registered =
                        tauri::async_runtime::block_on(manager.factory("http-observe")).is_some();
                    if !observe_factory_registered {
                        let factory = Arc::new(crate::adapters::observe::ObserveFactory::new());
                        tauri::async_runtime::block_on(manager.register_factory(factory))
                            .map_err(boxed)?;
                    }
                }

                #[cfg(feature = "grpc-client")]
                {
                    let registered =
                        tauri::async_runtime::block_on(manager.factory("grpc-client")).is_some();
                    if !registered {
                        let factory = Arc::new(crate::adapters::grpc_client::GrpcClientFactory::new());
                        tauri::async_runtime::block_on(manager.register_factory(factory))
                            .map_err(boxed)?;
                    }
                }

                #[cfg(feature = "websocket-client")]
                {
                    let registered =
                        tauri::async_runtime::block_on(manager.factory("websocket-client")).is_some();
                    if !registered {
                        let factory =
                            Arc::new(crate::adapters::websocket_client::WebSocketClientFactory::new());
                        tauri::async_runtime::block_on(manager.register_factory(factory))
                            .map_err(boxed)?;
                    }
                }

                let resource_dir = app.path().resource_dir().ok();
                let mut initial_specs = Vec::new();
                for service in &config.services {
                    let factory = tauri::async_runtime::block_on(manager.factory(&service.kind))
                        .ok_or_else(|| {
                            boxed(
                                BackgroundError::new(
                                    ErrorCode::UnknownKind,
                                    format!("unknown service kind '{}'", service.kind),
                                )
                                .with_service_id(service.id.clone()),
                            )
                        })?;
                    initial_specs.push(
                        service
                            .build_spec(factory.as_ref(), resource_dir.as_deref())
                            .map_err(boxed)?,
                    );
                }
                for service in services {
                    initial_specs.push(service(app));
                }

                let mut initial_ids = HashSet::new();
                for spec in &initial_specs {
                    let id = spec.service.meta().id.clone();
                    if !initial_ids.insert(id.clone()) {
                        return Err(boxed(
                            BackgroundError::new(
                                ErrorCode::DuplicateId,
                                format!("service '{id}' is registered more than once"),
                            )
                            .with_service_id(id),
                        ));
                    }
                }

                let config_file = config.config_file.as_deref().map(|configured| {
                    let path = PathBuf::from(configured);
                    if path.is_absolute() {
                        path
                    } else {
                        app.path()
                            .app_config_dir()
                            .map(|base| base.join(&path))
                            .unwrap_or(path)
                    }
                });

                let mut last_content = None;
                let mut previous = HashMap::new();
                let mut file_specs = Vec::new();
                if let Some(path) = &config_file {
                    match std::fs::read_to_string(path) {
                        Ok(content) => {
                            let file: ServiceFileConfig =
                                serde_json::from_str(&content).map_err(|error| {
                                    boxed(
                                        BackgroundError::new(
                                            ErrorCode::InvalidConfig,
                                            format!(
                                                "failed to parse config file '{}': {error}",
                                                path.display()
                                            ),
                                        ),
                                    )
                                })?;
                            file.validate().map_err(boxed)?;
                            let specs = tauri::async_runtime::block_on(build_file_specs(
                                app,
                                &manager,
                                &file.services,
                            ))
                            .map_err(boxed)?;
                            let file_ids: HashSet<ServiceId> = file
                                .services
                                .iter()
                                .map(|service| service.id.clone())
                                .collect();
                            for service in &file.services {
                                if initial_ids.contains(&service.id) {
                                    return Err(boxed(
                                        BackgroundError::new(
                                            ErrorCode::DuplicateId,
                                            format!("service '{}' is already registered", service.id),
                                        )
                                        .with_service_id(service.id.clone()),
                                    ));
                                }
                                for dependency in &service.depends_on {
                                    if !initial_ids.contains(dependency)
                                        && !file_ids.contains(dependency)
                                    {
                                        return Err(boxed(
                                            BackgroundError::new(
                                                ErrorCode::InvalidConfig,
                                                format!(
                                                    "service '{}' depends on unknown service '{dependency}'",
                                                    service.id
                                                ),
                                            )
                                            .with_service_id(service.id.clone()),
                                        ));
                                    }
                                }
                            }
                            file_specs = specs;
                            previous = service_config_map(&file).map_err(boxed)?;
                            last_content = Some(content);
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => {
                            return Err(boxed(BackgroundError::new(
                                ErrorCode::InvalidConfig,
                                format!(
                                    "failed to read config file '{}': {error}",
                                    path.display()
                                ),
                            )));
                        }
                    }
                }

                let has_shares = initial_specs
                    .iter()
                    .chain(file_specs.iter())
                    .any(|spec| spec.share.is_some());
                let registry_needed =
                    has_shares || config.config_file.is_some() || control_enabled;
                let registry_path = config
                    .shared_registry_path
                    .as_deref()
                    .map(|configured| {
                        let path = PathBuf::from(configured);
                        if path.is_absolute() {
                            path
                        } else {
                            app.path()
                                .app_data_dir()
                                .map(|base| base.join(&path))
                                .unwrap_or(path)
                        }
                    })
                    .or_else(|| {
                        if registry_needed {
                            app.path()
                                .app_data_dir()
                                .ok()
                                .map(|dir| dir.join("background-services.json"))
                        } else {
                            None
                        }
                    });
                if registry_needed && registry_path.is_none() {
                    return Err(boxed(BackgroundError::new(
                        ErrorCode::InvalidConfig,
                        "shared services require an available app data directory or sharedRegistryPath",
                    )));
                }
                if let Some(path) = registry_path.clone() {
                    let registry = SharedRegistry::new(
                        path,
                        Duration::from_millis(config.shared_registry_heartbeat_ms.max(10)),
                    )
                    .map_err(|error| {
                        boxed(BackgroundError::new(
                            ErrorCode::InvalidConfig,
                            format!("failed to initialize shared registry: {error}"),
                        ))
                    })?;
                    tauri::async_runtime::block_on(
                        manager.set_shared_registry(Arc::new(registry)),
                    );
                }

                for spec in initial_specs {
                    tauri::async_runtime::block_on(manager.register(spec)).map_err(boxed)?;
                }
                for spec in file_specs {
                    tauri::async_runtime::block_on(manager.register_managed(spec)).map_err(boxed)?;
                }

                if let Some(path) = config_file {
                    let app = app.clone();
                    let manager = manager.clone();
                    let interval = Duration::from_millis(config.config_watch_interval_ms.max(10));
                    tauri::async_runtime::spawn(watch_config_file(
                        app,
                        manager,
                        path,
                        interval,
                        last_content,
                        previous,
                    ));
                }

                #[cfg(feature = "control")]
                let management = {
                    if control_enabled {
                        let path = registry_path.clone().ok_or_else(|| {
                            boxed(BackgroundError::new(
                                ErrorCode::InvalidConfig,
                                "control requires an available shared registry path",
                            ))
                        })?;
                        let control = config.control.clone().ok_or_else(|| {
                            boxed(BackgroundError::new(
                                ErrorCode::InvalidConfig,
                                "control configuration is missing",
                            ))
                        })?;
                        let server = tauri::async_runtime::block_on(
                            crate::control_plane::ControlServer::start(
                                manager.clone(),
                                path,
                                control,
                            ),
                        )
                        .map_err(boxed)?;
                        Some(Arc::new(server))
                    } else {
                        None
                    }
                };

                #[cfg(feature = "control")]
                app.manage(Background::<R>::new(manager).with_control(management));
                #[cfg(not(feature = "control"))]
                app.manage(Background::<R>::new(manager));
                Ok(())
            })
            .on_event(move |app, event| match event {
                RunEvent::Ready => {
                    if let Some(background) = app.try_state::<Background<R>>() {
                        let manager = background.manager().clone();
                        tauri::async_runtime::spawn(async move {
                            let _ = manager.auto_start_all().await;
                        });
                    }
                }
                RunEvent::ExitRequested { api, code, .. } => {
                    if let Some(background) = app.try_state::<Background<R>>() {
                        if exiting.swap(true, Ordering::SeqCst) {
                            return;
                        }
                        api.prevent_exit();

                        let manager = background.manager().clone();
                        #[cfg(feature = "control")]
                        let control = background.control_server();
                        let app_handle: AppHandle<R> = app.clone();
                        let code = (*code).unwrap_or(0);
                        let timeout = manager.config().shutdown_timeout;

                        tauri::async_runtime::spawn(async move {
                            #[cfg(feature = "control")]
                            if let Some(control) = control {
                                control.shutdown().await;
                            }
                            let _ = tokio::time::timeout(timeout, manager.shutdown()).await;
                            app_handle.exit(code);
                        });
                    }
                }
                _ => {}
            })
            .build()
    }
}

/// Initializes the plugin with no custom factories or code-defined services.
pub fn init<R: Runtime>() -> TauriPlugin<R, Option<BackgroundConfig>> {
    BackgroundBuilder::new().build()
}

async fn build_file_specs<R: Runtime>(
    app: &AppHandle<R>,
    manager: &ServiceManager,
    services: &[ServiceConfig],
) -> Result<Vec<ServiceSpec>, BackgroundError> {
    let resource_dir = app.path().resource_dir().ok();
    let mut specs = Vec::with_capacity(services.len());
    for service in services {
        let factory = manager.factory(&service.kind).await.ok_or_else(|| {
            BackgroundError::new(
                ErrorCode::UnknownKind,
                format!("unknown kind '{}'", service.kind),
            )
            .with_service_id(service.id.clone())
        })?;
        specs.push(service.build_spec(factory.as_ref(), resource_dir.as_deref())?);
    }
    Ok(specs)
}

fn service_config_map(
    file: &ServiceFileConfig,
) -> Result<HashMap<ServiceId, serde_json::Value>, BackgroundError> {
    let mut map = HashMap::with_capacity(file.services.len());
    for service in &file.services {
        let value = serde_json::to_value(service).map_err(|error| {
            BackgroundError::new(
                ErrorCode::InvalidConfig,
                format!("failed to normalize service '{}': {error}", service.id),
            )
            .with_service_id(service.id.clone())
        })?;
        map.insert(service.id.clone(), value);
    }
    Ok(map)
}

async fn apply_file_content<R: Runtime>(
    app: &AppHandle<R>,
    manager: &ServiceManager,
    content: &str,
    previous: &HashMap<ServiceId, serde_json::Value>,
) -> Result<HashMap<ServiceId, serde_json::Value>, BackgroundError> {
    let file: ServiceFileConfig = serde_json::from_str(content).map_err(|error| {
        BackgroundError::new(
            ErrorCode::InvalidConfig,
            format!("failed to parse config file: {error}"),
        )
    })?;
    file.validate()?;
    let next = service_config_map(&file)?;

    let changed: HashSet<ServiceId> = file
        .services
        .iter()
        .filter(|service| previous.get(&service.id) != next.get(&service.id))
        .map(|service| service.id.clone())
        .collect();
    let removals: Vec<ServiceId> = previous
        .keys()
        .filter(|id| !next.contains_key(*id))
        .cloned()
        .collect();

    if changed.is_empty() && removals.is_empty() {
        return Ok(next);
    }

    let specs = build_file_specs(app, manager, &file.services).await?;
    let upserts: Vec<ServiceSpec> = specs
        .into_iter()
        .filter(|spec| changed.contains(&spec.service.meta().id))
        .collect();
    manager.apply_changes(upserts, removals).await?;
    Ok(next)
}

async fn watch_config_file<R: Runtime>(
    app: AppHandle<R>,
    manager: ServiceManager,
    path: PathBuf,
    interval: Duration,
    mut last_content: Option<String>,
    mut previous: HashMap<ServiceId, serde_json::Value>,
) {
    loop {
        tokio::time::sleep(interval).await;

        let read_path = path.clone();
        let read =
            tauri::async_runtime::spawn_blocking(move || std::fs::read_to_string(read_path)).await;
        let content = match read {
            Ok(Ok(content)) => content,
            _ => continue,
        };
        if last_content.as_deref() == Some(content.as_str()) {
            continue;
        }
        last_content = Some(content.clone());

        match apply_file_content(&app, &manager, &content, &previous).await {
            Ok(next) => {
                previous = next;
                events::emit_config_reload(&app, &path, None);
            }
            Err(error) => events::emit_config_reload(&app, &path, Some(error)),
        }
    }
}

fn boxed(error: BackgroundError) -> Box<dyn std::error::Error> {
    Box::new(error)
}
