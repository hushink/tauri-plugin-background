use serde::{Deserialize, Serialize};

use crate::core::policy::RestartReason;
use crate::core::service::ServiceId;
use crate::core::state::{HealthStatus, ServiceExit, ServiceSnapshot};

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum LogStream {
    Stdout,
    Stderr,
}

/// Core events emitted by participants and supervisor.
///
/// `Status` carries a full snapshot. Status events are low-frequency, so the
/// large variant is intentional; boxing would add an allocation on every emit.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind", content = "data")]
#[non_exhaustive]
pub enum ServiceEvent {
    Status {
        snapshot: ServiceSnapshot,
    },
    Health {
        id: ServiceId,
        health: HealthStatus,
        #[serde(skip_serializing_if = "Option::is_none")]
        message: Option<String>,
        #[serde(rename = "checkedAt")]
        #[cfg_attr(test, ts(type = "number"))]
        checked_at: u64,
    },
    Readiness {
        id: ServiceId,
        readiness: HealthStatus,
        #[serde(skip_serializing_if = "Option::is_none")]
        message: Option<String>,
        #[serde(rename = "checkedAt")]
        #[cfg_attr(test, ts(type = "number"))]
        checked_at: u64,
    },
    Log {
        id: ServiceId,
        stream: LogStream,
        line: String,
        #[cfg_attr(test, ts(type = "number"))]
        timestamp: u64,
    },
    LogDropped {
        id: ServiceId,
        #[cfg_attr(test, ts(type = "number"))]
        dropped: u64,
    },
    Restart {
        id: ServiceId,
        attempt: u32,
        #[serde(rename = "delayMs")]
        #[cfg_attr(test, ts(type = "number"))]
        delay_ms: u64,
        #[serde(rename = "nextRestartAt")]
        #[cfg_attr(test, ts(type = "number"))]
        next_restart_at: u64,
        reason: RestartReason,
    },
    Exit {
        id: ServiceId,
        exit: ServiceExit,
        #[serde(rename = "willRestart")]
        will_restart: bool,
    },
}

/// Sink implemented by the Tauri adapter and by tests.
pub trait EventSink: Send + Sync + 'static {
    fn emit(&self, event: ServiceEvent);
}
