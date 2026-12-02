use serde::{Deserialize, Serialize};
use std::fmt;

use crate::core::service::ServiceId;

/// Stable, machine-readable error codes returned to the frontend.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[non_exhaustive]
pub enum ErrorCode {
    NotFound,
    AlreadyExists,
    UnknownKind,
    InvalidConfig,
    DuplicateId,
    PrecheckFailed,
    StartFailed,
    StartTimeout,
    StopFailed,
    StopTimeout,
    KillFailed,
    HealthTimeout,
    Busy,
    Disabled,
    NotReady,
    PermissionDenied,
    NotRemovable,
    LimitExceeded,
    DynamicCreateNotAllowed,
    UnsupportedPlatform,
    Internal,
}

/// Public error shape shared by Tauri commands and service snapshots.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundError {
    pub code: ErrorCode,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service_id: Option<ServiceId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(test, ts(type = "unknown"))]
    pub details: Option<serde_json::Value>,
}

impl BackgroundError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            service_id: None,
            details: None,
        }
    }

    pub fn with_service_id(mut self, id: impl Into<ServiceId>) -> Self {
        self.service_id = Some(id.into());
        self
    }

    pub fn with_details(mut self, details: serde_json::Value) -> Self {
        self.details = Some(details);
        self
    }
}

impl fmt::Display for BackgroundError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code_str(), self.message)
    }
}

impl std::error::Error for BackgroundError {}

impl BackgroundError {
    fn code_str(&self) -> &'static str {
        match self.code {
            ErrorCode::NotFound => "NOT_FOUND",
            ErrorCode::AlreadyExists => "ALREADY_EXISTS",
            ErrorCode::UnknownKind => "UNKNOWN_KIND",
            ErrorCode::InvalidConfig => "INVALID_CONFIG",
            ErrorCode::DuplicateId => "DUPLICATE_ID",
            ErrorCode::PrecheckFailed => "PRECHECK_FAILED",
            ErrorCode::StartFailed => "START_FAILED",
            ErrorCode::StartTimeout => "START_TIMEOUT",
            ErrorCode::StopFailed => "STOP_FAILED",
            ErrorCode::StopTimeout => "STOP_TIMEOUT",
            ErrorCode::KillFailed => "KILL_FAILED",
            ErrorCode::HealthTimeout => "HEALTH_TIMEOUT",
            ErrorCode::Busy => "BUSY",
            ErrorCode::Disabled => "DISABLED",
            ErrorCode::NotReady => "NOT_READY",
            ErrorCode::PermissionDenied => "PERMISSION_DENIED",
            ErrorCode::NotRemovable => "NOT_REMOVABLE",
            ErrorCode::LimitExceeded => "LIMIT_EXCEEDED",
            ErrorCode::DynamicCreateNotAllowed => "DYNAMIC_CREATE_NOT_ALLOWED",
            ErrorCode::UnsupportedPlatform => "UNSUPPORTED_PLATFORM",
            ErrorCode::Internal => "INTERNAL",
        }
    }
}
