use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use reqwest::Client;
use serde::{Deserialize, Serialize};

use crate::core::error::{BackgroundError, ErrorCode};
use crate::core::factory::ServiceFactory;
use crate::core::health::{HealthProbe, HealthReport, HealthSpec, HealthTiming, health_probe_fn};
use crate::core::running::{RunningInfo, RunningService, StopMode};
use crate::core::service::{Service, ServiceContext, ServiceId, ServiceMeta};
use crate::core::spec::ServiceSpec;
use crate::core::state::HealthStatus;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ObserveConfig {
    pub url: String,
    #[serde(default = "default_expected_status")]
    pub expected_status: u16,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_interval_ms")]
    pub interval_ms: u64,
}

#[derive(Clone)]
enum ObserveKind {
    Http,
    WebSocket,
}

impl ObserveKind {
    fn detect(url: &str) -> Result<Self, String> {
        let parsed = reqwest::Url::parse(url).map_err(|error| error.to_string())?;
        match parsed.scheme() {
            "http" | "https" => Ok(Self::Http),
            "ws" | "wss" => {
                #[cfg(feature = "websocket-observe")]
                {
                    Ok(Self::WebSocket)
                }
                #[cfg(not(feature = "websocket-observe"))]
                {
                    Err("websocket observation requires the 'websocket-observe' feature".into())
                }
            }
            scheme => Err(format!("unsupported observe scheme '{scheme}'")),
        }
    }
}

/// Built-in observe-only adapter for an external HTTP/WebSocket backend.
///
/// The plugin does not own the backend process; start verifies availability and
/// the supervisor probes it for liveness.
pub struct ObserveFactory;

impl ObserveFactory {
    pub fn new() -> Self {
        Self
    }
}

impl Default for ObserveFactory {
    fn default() -> Self {
        Self::new()
    }
}

impl ServiceFactory for ObserveFactory {
    fn kind(&self) -> &'static str {
        "http-observe"
    }

    fn create(
        &self,
        id: ServiceId,
        config: serde_json::Value,
    ) -> Result<ServiceSpec, BackgroundError> {
        let config: ObserveConfig = serde_json::from_value(config).map_err(|error| {
            BackgroundError::new(ErrorCode::InvalidConfig, error.to_string())
                .with_service_id(id.clone())
        })?;
        let kind = ObserveKind::detect(&config.url).map_err(|message| {
            BackgroundError::new(ErrorCode::InvalidConfig, message).with_service_id(id.clone())
        })?;

        let client = Client::builder()
            .timeout(Duration::from_millis(config.timeout_ms.max(1)))
            .build()
            .map_err(|error| {
                BackgroundError::new(
                    ErrorCode::InvalidConfig,
                    format!("failed to build observe client: {error}"),
                )
                .with_service_id(id.clone())
            })?;

        let meta = ServiceMeta {
            id: id.clone(),
            name: id.to_string(),
            kind: "http-observe".into(),
            description: None,
            tags: vec![],
        };
        let health = build_health_probe(&config, &client);
        Ok(ServiceSpec::new(Arc::new(ObserveService {
            meta,
            config,
            client,
            kind,
        }))
        .with_health(health))
    }
}

struct ObserveService {
    meta: ServiceMeta,
    config: ObserveConfig,
    client: Client,
    kind: ObserveKind,
}

#[async_trait]
impl Service for ObserveService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        _ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        let report = probe_backend(&self.client, &self.config, &self.kind).await;
        if report.status != HealthStatus::Healthy {
            return Err(BackgroundError::new(
                ErrorCode::StartFailed,
                report
                    .message
                    .unwrap_or_else(|| format!("backend {} is not healthy", self.config.url)),
            )
            .with_service_id(self.meta.id.clone()));
        }

        Ok(Box::new(ObserveRunning {
            info: RunningInfo {
                pid: None,
                started_at: Some(now_ms()),
                metrics: Some(serde_json::json!({
                    "url": self.config.url,
                    "mode": "observe",
                })),
                alive: true,
            },
            alive: Arc::new(AtomicBool::new(true)),
        }))
    }
}

struct ObserveRunning {
    info: RunningInfo,
    alive: Arc<AtomicBool>,
}

#[async_trait]
impl RunningService for ObserveRunning {
    async fn stop(&mut self, _mode: StopMode) -> Result<(), BackgroundError> {
        self.alive.store(false, Ordering::SeqCst);
        Ok(())
    }

    fn info(&self) -> RunningInfo {
        let mut info = self.info.clone();
        info.alive = self.alive.load(Ordering::SeqCst);
        info
    }
}

fn build_health_probe(config: &ObserveConfig, client: &Client) -> HealthSpec {
    let probe_name = format!("observe:{}", config.url);
    let probe_config = config.clone();
    let probe_client = client.clone();
    let probe_kind = ObserveKind::detect(&config.url).unwrap_or(ObserveKind::Http);
    let interval = Duration::from_millis(config.interval_ms.max(500));
    let timeout = Duration::from_millis(config.timeout_ms.max(1));

    let probe: Arc<dyn HealthProbe> = Arc::new(health_probe_fn(probe_name, move |_ctx| {
        let config = probe_config.clone();
        let client = probe_client.clone();
        let kind = probe_kind.clone();
        async move { probe_backend(&client, &config, &kind).await }
    }));

    let mut health = HealthSpec::new(probe);
    health.timing = HealthTiming {
        startup_timeout: Duration::from_secs(10),
        startup_interval: Duration::from_millis(500),
        interval,
        timeout,
    };
    health
}

async fn probe_backend(
    client: &Client,
    config: &ObserveConfig,
    kind: &ObserveKind,
) -> HealthReport {
    let checked_at = now_ms();
    match kind {
        ObserveKind::Http => {
            let mut request = client.get(&config.url);
            for (key, value) in &config.headers {
                request = request.header(key.as_str(), value.as_str());
            }
            match request.send().await {
                Ok(response) => {
                    let status = response.status().as_u16();
                    if status == config.expected_status {
                        HealthReport::healthy(checked_at)
                    } else {
                        HealthReport::unhealthy(
                            format!("unexpected HTTP status {status}"),
                            checked_at,
                        )
                    }
                }
                Err(error) => {
                    HealthReport::unhealthy(format!("HTTP observe failed: {error}"), checked_at)
                }
            }
        }
        ObserveKind::WebSocket => {
            #[cfg(feature = "websocket-observe")]
            {
                match tokio::time::timeout(
                    Duration::from_millis(config.timeout_ms.max(1)),
                    tokio_tungstenite::connect_async(config.url.as_str()),
                )
                .await
                {
                    Ok(Ok((socket, _response))) => {
                        drop(socket);
                        HealthReport::healthy(checked_at)
                    }
                    Ok(Err(error)) => HealthReport::unhealthy(
                        format!("WebSocket connect failed: {error}"),
                        checked_at,
                    ),
                    Err(_) => HealthReport::unhealthy("WebSocket connect timed out", checked_at),
                }
            }
            #[cfg(not(feature = "websocket-observe"))]
            {
                let _ = client;
                HealthReport::unhealthy(
                    "websocket observation requires the 'websocket-observe' feature",
                    checked_at,
                )
            }
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn default_expected_status() -> u16 {
    200
}

fn default_timeout_ms() -> u64 {
    3_000
}

fn default_interval_ms() -> u64 {
    10_000
}
