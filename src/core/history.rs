use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::core::events::ServiceEvent;
use crate::core::policy::RestartReason;
use crate::core::service::ServiceId;
use crate::core::state::{HealthStatus, ServiceExit, ServicePhase};

/// Compact audit event derived from [`ServiceEvent`]. Log lines are not
/// duplicated here; use the log buffer/query for those.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind", content = "data")]
#[non_exhaustive]
pub enum ServiceAuditKind {
    Status {
        phase: ServicePhase,
        health: HealthStatus,
    },
    Health {
        health: HealthStatus,
        #[serde(skip_serializing_if = "Option::is_none")]
        message: Option<String>,
    },
    Restart {
        attempt: u32,
        reason: RestartReason,
    },
    Exit {
        exit: ServiceExit,
        #[serde(rename = "willRestart")]
        will_restart: bool,
    },
}

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceAuditEntry {
    pub id: ServiceId,
    /// Unix timestamp in milliseconds.
    #[cfg_attr(test, ts(type = "number"))]
    pub at: u64,
    pub kind: ServiceAuditKind,
}

impl ServiceAuditEntry {
    pub fn from_event(event: &ServiceEvent) -> Option<Self> {
        match event {
            ServiceEvent::Status { snapshot } => Some(Self {
                id: snapshot.meta.id.clone(),
                at: now_ms(),
                kind: ServiceAuditKind::Status {
                    phase: snapshot.phase,
                    health: snapshot.health,
                },
            }),
            ServiceEvent::Health {
                id,
                health,
                message,
                checked_at,
            } => Some(Self {
                id: id.clone(),
                at: *checked_at,
                kind: ServiceAuditKind::Health {
                    health: *health,
                    message: message.clone(),
                },
            }),
            ServiceEvent::Restart {
                id,
                attempt,
                reason,
                ..
            } => Some(Self {
                id: id.clone(),
                at: now_ms(),
                kind: ServiceAuditKind::Restart {
                    attempt: *attempt,
                    reason: *reason,
                },
            }),
            ServiceEvent::Exit {
                id,
                exit,
                will_restart,
            } => Some(Self {
                id: id.clone(),
                at: exit.at,
                kind: ServiceAuditKind::Exit {
                    exit: exit.clone(),
                    will_restart: *will_restart,
                },
            }),
            ServiceEvent::Readiness { .. }
            | ServiceEvent::Log { .. }
            | ServiceEvent::LogDropped { .. } => None,
        }
    }
}

/// Bounded per-service audit history. Entries are newest-last.
pub struct HistoryBuffer {
    capacity: usize,
    entries: Mutex<HashMap<ServiceId, VecDeque<ServiceAuditEntry>>>,
}

impl HistoryBuffer {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            entries: Mutex::new(HashMap::new()),
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Records an event if it is auditable. Returns whether it was stored.
    pub fn record_from_event(&self, event: &ServiceEvent) -> bool {
        let Some(entry) = ServiceAuditEntry::from_event(event) else {
            return false;
        };
        self.record(entry);
        true
    }

    pub fn record(&self, entry: ServiceAuditEntry) {
        let mut entries = self.entries();
        let queue = entries.entry(entry.id.clone()).or_default();
        if queue.len() >= self.capacity {
            queue.pop_front();
        }
        queue.push_back(entry);
    }

    pub fn get(&self, id: &ServiceId, limit: Option<usize>) -> Vec<ServiceAuditEntry> {
        let entries = self.entries();
        let Some(queue) = entries.get(id) else {
            return Vec::new();
        };
        match limit {
            None => queue.iter().cloned().collect(),
            Some(limit) => {
                let skip = queue.len().saturating_sub(limit);
                queue.iter().skip(skip).cloned().collect()
            }
        }
    }

    pub fn len(&self, id: &ServiceId) -> usize {
        self.entries()
            .get(id)
            .map(VecDeque::len)
            .unwrap_or_default()
    }

    pub fn is_empty(&self, id: &ServiceId) -> bool {
        self.len(id) == 0
    }

    pub fn clear(&self, id: &ServiceId) {
        self.entries().remove(id);
    }

    pub fn clear_all(&self) {
        self.entries().clear();
    }

    fn entries(&self) -> MutexGuard<'_, HashMap<ServiceId, VecDeque<ServiceAuditEntry>>> {
        self.entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
