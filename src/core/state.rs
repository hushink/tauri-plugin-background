use serde::{Deserialize, Serialize};

use crate::core::error::BackgroundError;
use crate::core::service::ServiceMeta;

/// Lifecycle phase of a managed service.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum ServicePhase {
    Stopped,
    Starting,
    Running,
    Stopping,
    Restarting,
    Failed,
}

/// Health is orthogonal to lifecycle phase: a running service may be unhealthy.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum HealthStatus {
    Unknown,
    Healthy,
    Unhealthy,
}

/// Why a running service stopped.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum ExitReason {
    Manual,
    Exited,
    Killed,
    Failed,
    Completed,
}

/// Exit information for one finished run.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceExit {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signal: Option<i32>,
    pub reason: ExitReason,
    /// Unix timestamp in milliseconds.
    #[cfg_attr(test, ts(type = "number"))]
    pub at: u64,
}

/// Flat, frontend-friendly view of one service.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceSnapshot {
    #[serde(flatten)]
    #[cfg_attr(test, ts(flatten))]
    pub meta: ServiceMeta,
    pub phase: ServicePhase,
    pub health: HealthStatus,
    pub auto_start: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    /// Unix timestamp in milliseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(test, ts(type = "number | null"))]
    pub started_at: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(test, ts(type = "number | null"))]
    pub uptime_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<BackgroundError>,
    pub restart_attempt: u32,
    /// Unix timestamp in milliseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(test, ts(type = "number | null"))]
    pub next_restart_at: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit: Option<ServiceExit>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(test, ts(type = "unknown"))]
    pub metrics: Option<serde_json::Value>,
}

impl ServiceSnapshot {
    /// Recomputes [`Self::uptime_ms`] from `started_at` at the supplied wall
    /// clock.
    ///
    /// Snapshots stored in `watch` channels are computed when they are
    /// published, so a query path must refresh this derived field; otherwise a
    /// running service without a health probe would keep reporting the uptime
    /// observed at startup.
    pub fn with_uptime_at(mut self, now_ms: u64) -> Self {
        self.uptime_ms = self
            .started_at
            .map(|started_at| now_ms.saturating_sub(started_at));
        self
    }
}

/// Result of `start` / `restart` after the first attempt completes.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum StartOutcome {
    Started,
    AlreadyRunning,
    AlreadyStarting,
    Restarting,
}

/// Result of `stop` / `kill`.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum StopOutcome {
    Stopped,
    AlreadyStopped,
}

/// Command response carrying both the outcome and the resulting snapshot.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommandResult<O> {
    pub outcome: O,
    pub snapshot: ServiceSnapshot,
}
