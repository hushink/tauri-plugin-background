use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::core::error::BackgroundError;
use crate::core::state::ServiceExit;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum StopMode {
    Graceful,
    Force,
}

/// Observable information about one running service.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunningInfo {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    /// Unix timestamp in milliseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics: Option<serde_json::Value>,
    pub alive: bool,
}

impl Default for RunningInfo {
    fn default() -> Self {
        Self {
            pid: None,
            started_at: None,
            metrics: None,
            alive: true,
        }
    }
}

/// A single running instance produced by [`crate::core::service::Service::start`].
#[async_trait]
pub trait RunningService: Send + Sync + 'static {
    async fn stop(&mut self, mode: StopMode) -> Result<(), BackgroundError>;

    /// Resolves when the service exits on its own. The default never resolves.
    async fn wait(&mut self) -> ServiceExit {
        std::future::pending::<ServiceExit>().await
    }

    fn info(&self) -> RunningInfo {
        RunningInfo::default()
    }

    /// Optional live CPU/memory values sampled by the adapter.
    fn metrics_handle(&self) -> Option<crate::core::metrics::RuntimeMetricsHandle> {
        None
    }
}
