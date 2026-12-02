use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use crate::core::service::ServiceId;
use crate::core::state::{HealthStatus, ServicePhase};

/// Mutable runtime values sampled by an adapter (currently the process
/// adapter). The supervisor reads this handle on demand.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RuntimeMetrics {
    pub cpu_percent: Option<f32>,
    pub memory_bytes: Option<u64>,
}

pub type RuntimeMetricsHandle = Arc<Mutex<RuntimeMetrics>>;

/// Frontend-facing snapshot of lifecycle and runtime metrics.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceMetrics {
    pub id: ServiceId,
    pub phase: ServicePhase,
    pub health: HealthStatus,
    #[cfg_attr(test, ts(type = "number | null"))]
    pub pid: Option<u32>,
    /// Unix timestamp in milliseconds since the current run started.
    #[cfg_attr(test, ts(type = "number | null"))]
    pub uptime_ms: Option<u64>,
    /// Cumulative restarts for this service since registration.
    pub restart_count: u32,
    #[cfg_attr(test, ts(type = "number | null"))]
    pub last_exit_code: Option<i32>,
    pub cpu_percent: Option<f32>,
    #[cfg_attr(test, ts(type = "number | null"))]
    pub memory_bytes: Option<u64>,
}
