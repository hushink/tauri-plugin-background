use std::sync::Arc;

use serde::Deserialize;
use tauri::ipc::CommandScope;

use crate::core::error::{BackgroundError, ErrorCode};

/// Capability scope entry, e.g. `{ "id": "yolo" }` or `{ "id": "*" }`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ServiceScope {
    pub(crate) id: String,
}

impl ServiceScope {
    fn matches(&self, id: &str) -> bool {
        self.id == "*" || self.id == id
    }
}

/// Returns true when the scope has no entries (unrestricted) or the id is
/// allowed and not denied.
pub(crate) fn scope_permits(
    allows: &[Arc<ServiceScope>],
    denies: &[Arc<ServiceScope>],
    id: &str,
) -> bool {
    if denies.iter().any(|scope| scope.matches(id)) {
        return false;
    }
    allows.is_empty() || allows.iter().any(|scope| scope.matches(id))
}

pub(crate) fn ensure_scope(
    scope: &CommandScope<ServiceScope>,
    id: &str,
) -> Result<(), BackgroundError> {
    if scope_permits(scope.allows(), scope.denies(), id) {
        Ok(())
    } else {
        Err(BackgroundError::new(
            ErrorCode::PermissionDenied,
            format!("service '{id}' is outside the permission scope"),
        )
        .with_service_id(id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope(id: &str) -> Arc<ServiceScope> {
        Arc::new(ServiceScope { id: id.into() })
    }

    #[test]
    fn empty_scope_is_unrestricted() {
        assert!(scope_permits(&[], &[], "anything"));
    }

    #[test]
    fn allow_scope_limits_ids_and_supports_wildcard() {
        assert!(scope_permits(&[scope("api")], &[], "api"));
        assert!(!scope_permits(&[scope("api")], &[], "db"));
        assert!(scope_permits(&[scope("*")], &[], "anything"));
    }

    #[test]
    fn deny_scope_wins_over_allow() {
        assert!(!scope_permits(&[scope("*")], &[scope("db")], "db"));
        assert!(scope_permits(&[scope("*")], &[scope("db")], "api"));
        assert!(!scope_permits(&[], &[scope("db")], "db"));
        assert!(scope_permits(&[], &[scope("db")], "api"));
    }
}
