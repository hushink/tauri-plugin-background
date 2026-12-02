use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;
use tonic::transport::Endpoint;

use crate::core::error::{BackgroundError, ErrorCode};
use crate::core::factory::ServiceFactory;
use crate::core::running::{RunningService, StopMode};
use crate::core::service::{Service, ServiceContext, ServiceId, ServiceMeta};
use crate::core::spec::ServiceSpec;
use crate::core::state::{ExitReason, ServiceExit};

/// Built-in kind name for runtime-configured gRPC clients.
pub const GRPC_CLIENT_KIND: &str = "grpc-client";

/// JSON configuration for a managed gRPC channel.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrpcClientConfig {
    pub endpoint: String,
    #[serde(default = "default_connect_timeout_ms")]
    pub connect_timeout_ms: u64,
}

/// Code-first builder for a service that owns and publishes a connected
/// [`tonic::transport::Channel`].
///
/// The channel is published as a typed value under the service id. It can be
/// resolved with a matching `ServiceKey<Channel>`, with
/// [`crate::plugin::Background::typed_service_by_id`], or by type when it is
/// the only running service publishing a channel.
pub struct GrpcClientServiceBuilder {
    id: ServiceId,
    endpoint: String,
    connect_timeout: Duration,
    auto_start: bool,
}

impl GrpcClientServiceBuilder {
    pub fn new(id: impl Into<ServiceId>, endpoint: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            endpoint: endpoint.into(),
            connect_timeout: Duration::from_millis(default_connect_timeout_ms()),
            auto_start: false,
        }
    }

    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout.max(Duration::from_millis(1));
        self
    }

    pub fn auto_start(mut self, auto_start: bool) -> Self {
        self.auto_start = auto_start;
        self
    }

    pub fn build(self) -> Result<ServiceSpec, BackgroundError> {
        validate_endpoint(&self.id, &self.endpoint)?;
        let meta = ServiceMeta {
            id: self.id.clone(),
            name: self.id.to_string(),
            kind: GRPC_CLIENT_KIND.into(),
            description: Some("managed gRPC channel".into()),
            tags: vec![],
        };
        Ok(ServiceSpec::new(Arc::new(GrpcClientService {
            meta,
            endpoint: self.endpoint,
            connect_timeout: self.connect_timeout,
        }))
        .with_auto_start(self.auto_start))
    }
}

/// Factory for `"grpc-client"` JSON services.
#[derive(Default)]
pub struct GrpcClientFactory;

impl GrpcClientFactory {
    pub fn new() -> Self {
        Self
    }
}

impl ServiceFactory for GrpcClientFactory {
    fn kind(&self) -> &'static str {
        GRPC_CLIENT_KIND
    }

    fn allows_dynamic_create(&self) -> bool {
        true
    }

    fn create(
        &self,
        id: ServiceId,
        config: serde_json::Value,
    ) -> Result<ServiceSpec, BackgroundError> {
        let config: GrpcClientConfig = serde_json::from_value(config).map_err(|error| {
            BackgroundError::new(ErrorCode::InvalidConfig, error.to_string())
                .with_service_id(id.clone())
        })?;
        GrpcClientServiceBuilder::new(id, config.endpoint)
            .connect_timeout(Duration::from_millis(config.connect_timeout_ms.max(1)))
            .build()
    }
}

struct GrpcClientService {
    meta: ServiceMeta,
    endpoint: String,
    connect_timeout: Duration,
}

#[async_trait]
impl Service for GrpcClientService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        let endpoint = Endpoint::from_shared(self.endpoint.clone()).map_err(|error| {
            BackgroundError::new(
                ErrorCode::InvalidConfig,
                format!("invalid gRPC endpoint '{}': {error}", self.endpoint),
            )
            .with_service_id(ctx.id.clone())
        })?;

        let endpoint = endpoint.connect_timeout(self.connect_timeout);
        let channel = match tokio::time::timeout(self.connect_timeout, endpoint.connect()).await {
            Ok(Ok(channel)) => channel,
            Ok(Err(error)) => {
                return Err(BackgroundError::new(
                    ErrorCode::StartFailed,
                    format!(
                        "failed to connect to gRPC endpoint '{}': {error}",
                        self.endpoint
                    ),
                )
                .with_service_id(ctx.id.clone()));
            }
            Err(_) => {
                return Err(BackgroundError::new(
                    ErrorCode::StartFailed,
                    format!(
                        "timed out connecting to gRPC endpoint '{}' after {:?}",
                        self.endpoint, self.connect_timeout
                    ),
                )
                .with_service_id(ctx.id.clone()));
            }
        };

        ctx.provide_service(Arc::new(channel))?;
        Ok(Box::new(GrpcClientRunning {
            cancel: CancellationToken::new(),
        }))
    }
}

struct GrpcClientRunning {
    cancel: CancellationToken,
}

#[async_trait]
impl RunningService for GrpcClientRunning {
    async fn stop(&mut self, _mode: StopMode) -> Result<(), BackgroundError> {
        self.cancel.cancel();
        Ok(())
    }

    async fn wait(&mut self) -> ServiceExit {
        self.cancel.cancelled().await;
        ServiceExit {
            code: None,
            signal: None,
            reason: ExitReason::Completed,
            at: now_ms(),
        }
    }
}

fn validate_endpoint(id: &ServiceId, endpoint: &str) -> Result<(), BackgroundError> {
    if endpoint.trim().is_empty() {
        return Err(BackgroundError::new(
            ErrorCode::InvalidConfig,
            "gRPC endpoint must not be empty",
        )
        .with_service_id(id.clone()));
    }
    Endpoint::from_shared(endpoint.to_string()).map_err(|error| {
        BackgroundError::new(
            ErrorCode::InvalidConfig,
            format!("invalid gRPC endpoint '{endpoint}': {error}"),
        )
        .with_service_id(id.clone())
    })?;
    Ok(())
}

fn default_connect_timeout_ms() -> u64 {
    5_000
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
