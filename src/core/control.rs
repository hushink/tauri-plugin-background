use serde::{Deserialize, Serialize};

use crate::core::service::ServiceId;

/// Enable/disable state plus the configured auto-start flag.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceControlState {
    pub id: ServiceId,
    pub enabled: bool,
    pub auto_start: bool,
}
