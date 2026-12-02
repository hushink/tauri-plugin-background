use std::sync::Arc;

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, EventSink, HealthStatus, HistoryBuffer, LogStream, ManagerConfig,
    RunningService, Service, ServiceAuditKind, ServiceContext, ServiceEvent, ServiceExit,
    ServiceId, ServiceManager, ServiceMeta, ServicePhase, ServiceSnapshot, ServiceSpec, StopMode,
};

struct NoopSink;

impl EventSink for NoopSink {
    fn emit(&self, _event: ServiceEvent) {}
}

fn snapshot(id: &str, phase: ServicePhase, health: HealthStatus) -> ServiceSnapshot {
    ServiceSnapshot {
        meta: ServiceMeta {
            id: ServiceId::new(id),
            name: id.into(),
            kind: "test".into(),
            description: None,
            tags: vec![],
        },
        phase,
        health,
        auto_start: false,
        pid: None,
        started_at: None,
        uptime_ms: None,
        last_error: None,
        restart_attempt: 0,
        next_restart_at: None,
        exit: None,
        metrics: None,
    }
}

fn exit(code: i32) -> ServiceExit {
    ServiceExit {
        code: Some(code),
        signal: None,
        reason: tauri_plugin_background::ExitReason::Exited,
        at: 100,
    }
}

#[test]
fn history_records_auditable_events_and_ignores_logs() {
    let history = HistoryBuffer::new(10);
    let id = ServiceId::new("svc");

    history.record_from_event(&ServiceEvent::Status {
        snapshot: snapshot("svc", ServicePhase::Running, HealthStatus::Healthy),
    });
    history.record_from_event(&ServiceEvent::Health {
        id: id.clone(),
        health: HealthStatus::Unhealthy,
        message: Some("probe failed".into()),
        checked_at: 50,
    });
    history.record_from_event(&ServiceEvent::Restart {
        id: id.clone(),
        attempt: 2,
        delay_ms: 100,
        next_restart_at: 200,
        reason: tauri_plugin_background::RestartReason::AbnormalExit,
    });
    history.record_from_event(&ServiceEvent::Exit {
        id: id.clone(),
        exit: exit(7),
        will_restart: true,
    });
    assert!(!history.record_from_event(&ServiceEvent::Log {
        id: id.clone(),
        stream: LogStream::Stdout,
        line: "hello".into(),
        timestamp: 1,
    }));
    assert!(!history.record_from_event(&ServiceEvent::LogDropped {
        id: id.clone(),
        dropped: 2,
    }));

    let entries = history.get(&id, None);
    assert_eq!(entries.len(), 4);
    assert!(matches!(
        entries[0].kind,
        ServiceAuditKind::Status {
            phase: ServicePhase::Running,
            health: HealthStatus::Healthy
        }
    ));
    assert!(matches!(
        entries[1].kind,
        ServiceAuditKind::Health {
            health: HealthStatus::Unhealthy,
            ..
        }
    ));
    assert_eq!(entries[1].at, 50);
    assert!(matches!(
        entries[2].kind,
        ServiceAuditKind::Restart { attempt: 2, .. }
    ));
    assert!(matches!(
        entries[3].kind,
        ServiceAuditKind::Exit {
            will_restart: true,
            ..
        }
    ));
    assert_eq!(entries[3].at, 100);
}

#[test]
fn history_is_per_service_bounded_and_clearable() {
    let history = HistoryBuffer::new(2);
    for phase in [
        ServicePhase::Starting,
        ServicePhase::Running,
        ServicePhase::Stopped,
    ] {
        history.record_from_event(&ServiceEvent::Status {
            snapshot: snapshot("svc", phase, HealthStatus::Unknown),
        });
    }
    history.record_from_event(&ServiceEvent::Status {
        snapshot: snapshot("other", ServicePhase::Running, HealthStatus::Healthy),
    });

    let entries = history.get(&ServiceId::new("svc"), None);
    assert_eq!(entries.len(), 2);
    assert!(matches!(
        entries[0].kind,
        ServiceAuditKind::Status {
            phase: ServicePhase::Running,
            ..
        }
    ));
    assert!(matches!(
        entries[1].kind,
        ServiceAuditKind::Status {
            phase: ServicePhase::Stopped,
            ..
        }
    ));

    history.clear(&ServiceId::new("svc"));
    assert!(history.get(&ServiceId::new("svc"), None).is_empty());
    assert_eq!(history.get(&ServiceId::new("other"), None).len(), 1);
}

struct DummyRunning;

#[async_trait]
impl RunningService for DummyRunning {
    async fn stop(&mut self, _mode: StopMode) -> Result<(), BackgroundError> {
        Ok(())
    }
}

struct DummyService {
    meta: ServiceMeta,
}

#[async_trait]
impl Service for DummyService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        _ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        Ok(Box::new(DummyRunning))
    }
}

fn dummy_spec(id: &str) -> ServiceSpec {
    ServiceSpec::new(Arc::new(DummyService {
        meta: ServiceMeta {
            id: ServiceId::new(id),
            name: id.into(),
            kind: "dummy".into(),
            description: None,
            tags: vec![],
        },
    }))
}

#[tokio::test]
async fn manager_queries_and_clears_history() {
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    manager.register(dummy_spec("svc")).await.unwrap();
    manager.register(dummy_spec("other")).await.unwrap();

    manager
        .history_buffer()
        .record_from_event(&ServiceEvent::Status {
            snapshot: snapshot("svc", ServicePhase::Running, HealthStatus::Healthy),
        });
    manager
        .history_buffer()
        .record_from_event(&ServiceEvent::Status {
            snapshot: snapshot("other", ServicePhase::Running, HealthStatus::Healthy),
        });

    assert_eq!(manager.history("svc", None).await.unwrap().len(), 1);
    assert_eq!(manager.history("svc", Some(0)).await.unwrap().len(), 0);

    manager.clear_history("svc").await.unwrap();
    assert!(manager.history("svc", None).await.unwrap().is_empty());
    assert_eq!(manager.history("other", None).await.unwrap().len(), 1);

    manager.clear_all_history().await;
    assert!(manager.history("other", None).await.unwrap().is_empty());
}

#[tokio::test]
async fn manager_history_requires_a_registered_service() {
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    assert_eq!(
        manager.history("missing", None).await.unwrap_err().code,
        tauri_plugin_background::ErrorCode::NotFound
    );
    assert_eq!(
        manager.clear_history("missing").await.unwrap_err().code,
        tauri_plugin_background::ErrorCode::NotFound
    );
}

#[test]
fn default_permissions_include_read_only_history() {
    let default = include_str!("../permissions/default.toml");
    assert!(default.contains("allow-history"));
    assert!(!default.contains("allow-clear-history"));
}
