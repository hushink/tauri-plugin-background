//! Authenticated loopback control plane for cross-process management.
//!
//! The process that owns the service manager can expose a local HTTP endpoint.
//! Its discovery file (URL, bearer token, owner pid, freshness) lives next to
//! the shared registry so other local processes can find and control it.

use std::fmt;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::core::config::ControlConfig;
use crate::core::control::ServiceControlState;
use crate::core::error::{BackgroundError, ErrorCode};
use crate::core::logs::ServiceLog;
use crate::core::manager::ServiceManager;
use crate::core::metrics::ServiceMetrics;
use crate::core::service::ServiceId;
use crate::core::state::{
    CommandResult, HealthStatus, ServicePhase, ServiceSnapshot, StartOutcome, StopOutcome,
};

pub const CONTROL_ENDPOINT_VERSION: u32 = 1;
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Discovery record for a live control server.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlEndpoint {
    pub version: u32,
    pub owner_pid: u32,
    /// Full URL including the `/control` path.
    pub url: String,
    pub token: String,
    /// Unix timestamp in milliseconds.
    pub updated_at: u64,
    pub stale_after_ms: u64,
}

impl ControlEndpoint {
    pub fn is_stale(&self, now_ms: u64) -> bool {
        now_ms.saturating_sub(self.updated_at) > self.stale_after_ms
    }
}

/// One control request, shared by the client and server.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlRequest {
    pub action: ControlAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<ServiceId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum ControlAction {
    List,
    Status,
    Start,
    Stop,
    Restart,
    Kill,
    Logs,
    Metrics,
    States,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlResponse {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<BackgroundError>,
}

impl ControlResponse {
    fn success(data: Value) -> Self {
        Self {
            ok: true,
            data: Some(data),
            error: None,
        }
    }

    fn failure(error: BackgroundError) -> Self {
        Self {
            ok: false,
            data: None,
            error: Some(error),
        }
    }
}

#[derive(Clone)]
struct ServerState {
    manager: ServiceManager,
    token: Arc<str>,
}

/// Authenticated client for a control server. It discovers the endpoint from
/// the discovery file next to the shared registry.
pub struct ControlClient {
    endpoint: ControlEndpoint,
    http: reqwest::Client,
}

impl fmt::Debug for ControlClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ControlClient")
            .field("url", &self.endpoint.url)
            .finish_non_exhaustive()
    }
}

impl ControlClient {
    /// Reads and validates the control discovery file derived from
    /// `registry_path`.
    pub fn discover(registry_path: impl AsRef<Path>) -> Result<Self, BackgroundError> {
        let path = control_endpoint_path(registry_path.as_ref());
        let endpoint = read_control_endpoint(&path).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                BackgroundError::new(
                    ErrorCode::NotFound,
                    format!("control endpoint '{}' does not exist", path.display()),
                )
            } else {
                BackgroundError::new(
                    ErrorCode::Internal,
                    format!(
                        "failed to read control endpoint '{}': {error}",
                        path.display()
                    ),
                )
            }
        })?;
        if endpoint.is_stale(now_ms()) {
            return Err(BackgroundError::new(
                ErrorCode::NotFound,
                "control endpoint is stale; the owner may have exited",
            ));
        }
        Self::from_endpoint(endpoint)
    }

    pub fn from_endpoint(endpoint: ControlEndpoint) -> Result<Self, BackgroundError> {
        if endpoint.url.trim().is_empty() || endpoint.token.trim().is_empty() {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "control endpoint URL and token must not be empty",
            ));
        }
        let http = reqwest::Client::builder()
            .timeout(DEFAULT_REQUEST_TIMEOUT)
            .build()
            .map_err(|error| {
                BackgroundError::new(
                    ErrorCode::Internal,
                    format!("failed to build control HTTP client: {error}"),
                )
            })?;
        Ok(Self { endpoint, http })
    }

    pub fn endpoint(&self) -> &ControlEndpoint {
        &self.endpoint
    }

    pub async fn request(
        &self,
        request: &ControlRequest,
    ) -> Result<ControlResponse, BackgroundError> {
        let body = serde_json::to_vec(request).map_err(|error| {
            BackgroundError::new(
                ErrorCode::Internal,
                format!("failed to encode control request: {error}"),
            )
        })?;
        let response = self
            .http
            .post(&self.endpoint.url)
            .header(
                header::AUTHORIZATION,
                format!("Bearer {}", self.endpoint.token),
            )
            .header(header::CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(|error| {
                BackgroundError::new(
                    ErrorCode::Internal,
                    format!("control request failed: {error}"),
                )
            })?;

        let status = response.status();
        let bytes = response.bytes().await.map_err(|error| {
            BackgroundError::new(
                ErrorCode::Internal,
                format!("failed to read control response: {error}"),
            )
        })?;

        if status == reqwest::StatusCode::UNAUTHORIZED {
            return Err(BackgroundError::new(
                ErrorCode::PermissionDenied,
                "control server rejected the bearer token",
            ));
        }
        if !status.is_success() {
            return Err(BackgroundError::new(
                ErrorCode::Internal,
                format!("control server returned HTTP {status}"),
            ));
        }

        serde_json::from_slice(&bytes).map_err(|error| {
            BackgroundError::new(
                ErrorCode::Internal,
                format!("failed to decode control response: {error}"),
            )
        })
    }

    pub async fn list(&self) -> Result<Vec<ServiceSnapshot>, BackgroundError> {
        self.decode(ControlAction::List, None, None).await
    }

    pub async fn status(&self, id: &str) -> Result<ServiceSnapshot, BackgroundError> {
        self.decode(ControlAction::Status, Some(id), None).await
    }

    pub async fn start(&self, id: &str) -> Result<CommandResult<StartOutcome>, BackgroundError> {
        self.decode(ControlAction::Start, Some(id), None).await
    }

    pub async fn stop(&self, id: &str) -> Result<CommandResult<StopOutcome>, BackgroundError> {
        self.decode(ControlAction::Stop, Some(id), None).await
    }

    pub async fn restart(&self, id: &str) -> Result<CommandResult<StartOutcome>, BackgroundError> {
        self.decode(ControlAction::Restart, Some(id), None).await
    }

    pub async fn kill(&self, id: &str) -> Result<CommandResult<StopOutcome>, BackgroundError> {
        self.decode(ControlAction::Kill, Some(id), None).await
    }

    pub async fn logs(
        &self,
        id: &str,
        limit: Option<usize>,
    ) -> Result<Vec<ServiceLog>, BackgroundError> {
        self.decode(ControlAction::Logs, Some(id), limit).await
    }

    pub async fn metrics(&self, id: &str) -> Result<ServiceMetrics, BackgroundError> {
        self.decode(ControlAction::Metrics, Some(id), None).await
    }

    pub async fn states(&self) -> Result<Vec<ServiceControlState>, BackgroundError> {
        self.decode(ControlAction::States, None, None).await
    }

    /// Fetches the Prometheus text exposition served by `/metrics`.
    pub async fn metrics_text(&self) -> Result<String, BackgroundError> {
        let url = self
            .endpoint
            .url
            .strip_suffix("/control")
            .map(|base| format!("{base}/metrics"))
            .unwrap_or_else(|| format!("{}/metrics", self.endpoint.url));
        let response = self
            .http
            .get(url)
            .header(
                header::AUTHORIZATION,
                format!("Bearer {}", self.endpoint.token),
            )
            .send()
            .await
            .map_err(|error| {
                BackgroundError::new(
                    ErrorCode::Internal,
                    format!("metrics request failed: {error}"),
                )
            })?;
        let status = response.status();
        if status == reqwest::StatusCode::UNAUTHORIZED {
            return Err(BackgroundError::new(
                ErrorCode::PermissionDenied,
                "control server rejected the bearer token",
            ));
        }
        if !status.is_success() {
            return Err(BackgroundError::new(
                ErrorCode::Internal,
                format!("metrics endpoint returned HTTP {status}"),
            ));
        }
        response.text().await.map_err(|error| {
            BackgroundError::new(
                ErrorCode::Internal,
                format!("failed to read metrics response: {error}"),
            )
        })
    }

    async fn decode<T: DeserializeOwned>(
        &self,
        action: ControlAction,
        id: Option<&str>,
        limit: Option<usize>,
    ) -> Result<T, BackgroundError> {
        let response = self
            .request(&ControlRequest {
                action,
                id: id.map(ServiceId::new),
                limit,
            })
            .await?;
        if !response.ok {
            return Err(response.error.unwrap_or_else(|| {
                BackgroundError::new(ErrorCode::Internal, "control request failed")
            }));
        }
        let data = response.data.ok_or_else(|| {
            BackgroundError::new(ErrorCode::Internal, "control response did not include data")
        })?;
        serde_json::from_value(data).map_err(|error| {
            BackgroundError::new(
                ErrorCode::Internal,
                format!("failed to decode control payload: {error}"),
            )
        })
    }
}

/// Running loopback control server.
pub struct ControlServerHandle {
    endpoint: ControlEndpoint,
    endpoint_path: PathBuf,
    cancel: CancellationToken,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl fmt::Debug for ControlServerHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ControlServerHandle")
            .field("url", &self.endpoint.url)
            .field("owner_pid", &self.endpoint.owner_pid)
            .finish_non_exhaustive()
    }
}

impl ControlServerHandle {
    pub fn endpoint(&self) -> &ControlEndpoint {
        &self.endpoint
    }

    pub fn url(&self) -> &str {
        &self.endpoint.url
    }

    /// Stops the HTTP server and heartbeat, then removes the discovery file if
    /// it still belongs to this server.
    pub async fn shutdown(&self) {
        self.cancel.cancel();
        let tasks = match self.tasks.lock() {
            Ok(mut tasks) => std::mem::take(&mut *tasks),
            Err(poisoned) => std::mem::take(&mut *poisoned.into_inner()),
        };
        for task in tasks {
            let abort = task.abort_handle();
            if tokio::time::timeout(Duration::from_secs(1), task)
                .await
                .is_err()
            {
                abort.abort();
            }
        }
        remove_endpoint_if_owned(&self.endpoint_path, &self.endpoint.token);
    }
}

/// The control plane server entry point.
pub struct ControlServer;

impl ControlServer {
    /// Starts a loopback HTTP server for `manager` and publishes its discovery
    /// file next to the shared registry.
    ///
    /// A fresh discovery file owned by another process makes this fail with
    /// `BUSY`, enforcing a single live owner.
    pub async fn start(
        manager: ServiceManager,
        registry_path: impl AsRef<Path>,
        config: ControlConfig,
    ) -> Result<ControlServerHandle, BackgroundError> {
        if !config.is_enabled() {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "control server is disabled",
            ));
        }
        config.validate()?;
        let bind = config.bind_addr()?;
        let endpoint_path = control_endpoint_path(registry_path.as_ref());

        if let Ok(existing) = read_control_endpoint(&endpoint_path)
            && !existing.is_stale(now_ms())
        {
            return Err(BackgroundError::new(
                ErrorCode::Busy,
                format!(
                    "control endpoint '{}' is already owned by pid {}",
                    endpoint_path.display(),
                    existing.owner_pid
                ),
            ));
        }

        let listener = TcpListener::bind(bind).await.map_err(|error| {
            BackgroundError::new(
                ErrorCode::Internal,
                format!("failed to bind control server at {bind}: {error}"),
            )
        })?;
        let address = listener.local_addr().map_err(|error| {
            BackgroundError::new(
                ErrorCode::Internal,
                format!("failed to read control server address: {error}"),
            )
        })?;

        let token = generate_token()?;
        let endpoint = ControlEndpoint {
            version: CONTROL_ENDPOINT_VERSION,
            owner_pid: std::process::id(),
            url: format!("http://{address}/control"),
            token: token.clone(),
            updated_at: now_ms(),
            stale_after_ms: config.stale_after_ms,
        };
        write_control_endpoint(&endpoint_path, &endpoint)?;

        let cancel = CancellationToken::new();
        let state = ServerState {
            manager,
            token: Arc::from(token.as_str()),
        };
        let router = Router::new()
            .route("/control", post(handle_control))
            .route("/metrics", get(handle_metrics))
            .with_state(state);

        let server_cancel = cancel.clone();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router)
                .with_graceful_shutdown(server_cancel.cancelled_owned())
                .await;
        });
        let heartbeat = tokio::spawn(heartbeat_loop(
            endpoint_path.clone(),
            token.clone(),
            Duration::from_millis(config.heartbeat_ms.max(1)),
            cancel.clone(),
        ));

        Ok(ControlServerHandle {
            endpoint,
            endpoint_path,
            cancel,
            tasks: Mutex::new(vec![server, heartbeat]),
        })
    }
}

async fn handle_control(
    State(state): State<ServerState>,
    headers: HeaderMap,
    Json(request): Json<ControlRequest>,
) -> Response {
    if !authorized(&headers, &state.token) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(ControlResponse::failure(BackgroundError::new(
                ErrorCode::PermissionDenied,
                "missing or invalid bearer token",
            ))),
        )
            .into_response();
    }

    match execute(&state.manager, request).await {
        Ok(data) => Json(ControlResponse::success(data)).into_response(),
        Err(error) => Json(ControlResponse::failure(error)).into_response(),
    }
}

async fn handle_metrics(State(state): State<ServerState>, headers: HeaderMap) -> Response {
    if !authorized(&headers, &state.token) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(ControlResponse::failure(BackgroundError::new(
                ErrorCode::PermissionDenied,
                "missing or invalid bearer token",
            ))),
        )
            .into_response();
    }
    let body = render_prometheus(&state.manager.list().await);
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], body).into_response()
}

/// Renders a minimal Prometheus exposition for the current service snapshots.
pub fn render_prometheus(snapshots: &[ServiceSnapshot]) -> String {
    let mut output = String::new();
    output.push_str("# HELP background_service_up 1 when the service is running.\n");
    output.push_str("# TYPE background_service_up gauge\n");
    for snapshot in snapshots {
        let up = u8::from(snapshot.phase == ServicePhase::Running);
        output.push_str(&format!(
            "background_service_up{{service=\"{}\"}} {up}\n",
            escape_label(&snapshot.meta.id)
        ));
    }
    output.push_str("# HELP background_service_restart_attempt Current restart attempt count.\n");
    output.push_str("# TYPE background_service_restart_attempt gauge\n");
    for snapshot in snapshots {
        output.push_str(&format!(
            "background_service_restart_attempt{{service=\"{}\"}} {}\n",
            escape_label(&snapshot.meta.id),
            snapshot.restart_attempt
        ));
    }
    output.push_str("# HELP background_service_health 1 healthy, 0 unhealthy, -1 unknown.\n");
    output.push_str("# TYPE background_service_health gauge\n");
    for snapshot in snapshots {
        let health = match snapshot.health {
            HealthStatus::Healthy => 1,
            HealthStatus::Unhealthy => 0,
            HealthStatus::Unknown => -1,
        };
        output.push_str(&format!(
            "background_service_health{{service=\"{}\"}} {health}\n",
            escape_label(&snapshot.meta.id)
        ));
    }
    output.push_str("# HELP background_service_uptime_ms Service uptime in milliseconds.\n");
    output.push_str("# TYPE background_service_uptime_ms gauge\n");
    for snapshot in snapshots {
        output.push_str(&format!(
            "background_service_uptime_ms{{service=\"{}\"}} {}\n",
            escape_label(&snapshot.meta.id),
            snapshot.uptime_ms.unwrap_or(0)
        ));
    }
    output
}

fn escape_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

async fn execute(
    manager: &ServiceManager,
    request: ControlRequest,
) -> Result<Value, BackgroundError> {
    match request.action {
        ControlAction::List => to_value(manager.list().await),
        ControlAction::Status => {
            let id = required_id(&request)?;
            to_value(manager.status(id.as_str()).await?)
        }
        ControlAction::Start => {
            let id = required_id(&request)?;
            to_value(manager.start(id.as_str()).await?)
        }
        ControlAction::Stop => {
            let id = required_id(&request)?;
            to_value(manager.stop(id.as_str()).await?)
        }
        ControlAction::Restart => {
            let id = required_id(&request)?;
            to_value(manager.restart(id.as_str()).await?)
        }
        ControlAction::Kill => {
            let id = required_id(&request)?;
            to_value(manager.kill(id.as_str()).await?)
        }
        ControlAction::Logs => {
            let id = required_id(&request)?;
            to_value(manager.logs(id.as_str(), request.limit).await?)
        }
        ControlAction::Metrics => {
            let id = required_id(&request)?;
            to_value(manager.metrics(id.as_str()).await?)
        }
        ControlAction::States => to_value(manager.states().await),
    }
}

fn required_id(request: &ControlRequest) -> Result<ServiceId, BackgroundError> {
    request.id.clone().ok_or_else(|| {
        BackgroundError::new(
            ErrorCode::InvalidConfig,
            format!("control action {:?} requires an id", request.action),
        )
    })
}

fn to_value<T: Serialize>(value: T) -> Result<Value, BackgroundError> {
    serde_json::to_value(value).map_err(|error| {
        BackgroundError::new(
            ErrorCode::Internal,
            format!("failed to encode control response: {error}"),
        )
    })
}

fn authorized(headers: &HeaderMap, expected: &str) -> bool {
    let Some(value) = headers.get(header::AUTHORIZATION) else {
        return false;
    };
    let Ok(value) = value.to_str() else {
        return false;
    };
    let Some(token) = value.strip_prefix("Bearer ") else {
        return false;
    };
    constant_time_eq(token.as_bytes(), expected.as_bytes())
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0_u8;
    for (a, b) in left.iter().zip(right) {
        difference |= a ^ b;
    }
    difference == 0
}

async fn heartbeat_loop(
    path: PathBuf,
    token: String,
    interval: Duration,
    cancel: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = tokio::time::sleep(interval) => {
                let Ok(mut endpoint) = read_control_endpoint(&path) else {
                    break;
                };
                if endpoint.token != token {
                    break;
                }
                endpoint.updated_at = now_ms();
                let _ = write_control_endpoint(&path, &endpoint);
            }
        }
    }
}

/// Discovery file path derived from the shared registry path.
pub fn control_endpoint_path(registry_path: &Path) -> PathBuf {
    let file_name = registry_path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "background-services.json".into());
    registry_path.with_file_name(format!("{file_name}.control.json"))
}

pub fn read_control_endpoint(path: &Path) -> std::io::Result<ControlEndpoint> {
    let content = std::fs::read_to_string(path)?;
    serde_json::from_str(&content).map_err(std::io::Error::other)
}

fn write_control_endpoint(path: &Path, endpoint: &ControlEndpoint) -> Result<(), BackgroundError> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|error| {
            BackgroundError::new(
                ErrorCode::Internal,
                format!(
                    "failed to create control directory '{}': {error}",
                    parent.display()
                ),
            )
        })?;
    }
    let data = serde_json::to_vec_pretty(endpoint).map_err(|error| {
        BackgroundError::new(
            ErrorCode::Internal,
            format!("failed to encode control endpoint: {error}"),
        )
    })?;
    let file_name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "background-control.json".into());
    let temporary = path.with_file_name(format!("{file_name}.{}.tmp", std::process::id()));

    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&temporary).map_err(|error| {
        BackgroundError::new(
            ErrorCode::Internal,
            format!(
                "failed to write control endpoint '{}': {error}",
                temporary.display()
            ),
        )
    })?;
    use std::io::Write;
    file.write_all(&data).map_err(|error| {
        BackgroundError::new(
            ErrorCode::Internal,
            format!("failed to write control endpoint: {error}"),
        )
    })?;
    file.sync_all().map_err(|error| {
        BackgroundError::new(
            ErrorCode::Internal,
            format!("failed to sync control endpoint: {error}"),
        )
    })?;
    if std::fs::rename(&temporary, path).is_err() {
        let _ = std::fs::remove_file(path);
        if let Err(error) = std::fs::rename(&temporary, path) {
            let _ = std::fs::remove_file(&temporary);
            return Err(BackgroundError::new(
                ErrorCode::Internal,
                format!(
                    "failed to publish control endpoint '{}': {error}",
                    path.display()
                ),
            ));
        }
    }
    Ok(())
}

fn remove_endpoint_if_owned(path: &Path, token: &str) {
    let owned = read_control_endpoint(path)
        .map(|endpoint| endpoint.token == token)
        .unwrap_or(false);
    if owned {
        let _ = std::fs::remove_file(path);
    }
}

fn generate_token() -> Result<String, BackgroundError> {
    let mut bytes = [0_u8; 32];
    getrandom::fill(&mut bytes).map_err(|error| {
        BackgroundError::new(
            ErrorCode::Internal,
            format!("failed to generate control token: {error}"),
        )
    })?;
    let mut token = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(&mut token, "{byte:02x}");
    }
    Ok(token)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Parses a phase from control payloads; kept public for clients that only
/// deserialize opaque JSON. Prefer the typed [`ControlClient`] methods.
pub fn phase_from_value(value: &Value) -> Option<ServicePhase> {
    value
        .get("phase")
        .and_then(|phase| serde_json::from_value(phase.clone()).ok())
}
