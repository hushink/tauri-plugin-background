use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use tauri::{AppHandle, Emitter, Runtime};
use tokio::sync::mpsc;

use crate::core::error::BackgroundError;
use crate::core::events::{EventSink, LogStream, ServiceEvent};
use crate::core::history::HistoryBuffer;
use crate::core::logs::{LogBuffer, ServiceLog};
use crate::core::policy::RestartReason;
use crate::core::redact::Redactor;
use crate::core::service::ServiceId;
use crate::core::state::{HealthStatus, ServiceExit, ServiceSnapshot};

const LOG_CHANNEL_CAPACITY: usize = 1024;

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct StatusPayload {
    snapshot: ServiceSnapshot,
}

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct HealthPayload {
    id: ServiceId,
    health: HealthStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    message: Option<String>,
    #[cfg_attr(test, ts(type = "number"))]
    checked_at: u64,
}

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct ReadinessPayload {
    id: ServiceId,
    readiness: HealthStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    message: Option<String>,
    #[cfg_attr(test, ts(type = "number"))]
    checked_at: u64,
}

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct LogPayload {
    id: ServiceId,
    #[serde(skip_serializing_if = "Option::is_none")]
    stream: Option<LogStream>,
    #[serde(skip_serializing_if = "Option::is_none")]
    line: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(test, ts(type = "number | null"))]
    dropped: Option<u64>,
    #[cfg_attr(test, ts(type = "number"))]
    timestamp: u64,
}

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct RestartPayload {
    id: ServiceId,
    attempt: u32,
    #[cfg_attr(test, ts(type = "number"))]
    delay_ms: u64,
    #[cfg_attr(test, ts(type = "number"))]
    next_restart_at: u64,
    reason: RestartReason,
}

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct ExitPayload {
    id: ServiceId,
    exit: ServiceExit,
    will_restart: bool,
}

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct ConfigReloadPayload {
    path: String,
    ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<BackgroundError>,
    #[cfg_attr(test, ts(type = "number"))]
    at: u64,
}

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct LogBatchEntry {
    id: ServiceId,
    stream: LogStream,
    line: String,
    #[cfg_attr(test, ts(type = "number"))]
    timestamp: u64,
}

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct LogDroppedEntry {
    id: ServiceId,
    #[cfg_attr(test, ts(type = "number"))]
    dropped: u64,
    #[cfg_attr(test, ts(type = "number"))]
    timestamp: u64,
}

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct LogBatchPayload {
    entries: Vec<LogBatchEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    dropped: Option<Vec<LogDroppedEntry>>,
}

/// Accumulates log lines for one `background://log-batch` event.
struct LogBatchBuffer {
    max_entries: usize,
    entries: Vec<LogBatchEntry>,
    dropped: Vec<LogDroppedEntry>,
}

impl LogBatchBuffer {
    fn new(max_entries: usize) -> Self {
        Self {
            max_entries: max_entries.max(1),
            entries: Vec::new(),
            dropped: Vec::new(),
        }
    }

    fn push(&mut self, event: ServiceEvent) {
        if let ServiceEvent::Log {
            id,
            stream,
            line,
            timestamp,
        } = event
        {
            self.entries.push(LogBatchEntry {
                id,
                stream,
                line,
                timestamp,
            });
        }
    }

    fn is_full(&self) -> bool {
        self.entries.len() >= self.max_entries
    }

    fn collect_dropped(&mut self, dropped: &Mutex<HashMap<ServiceId, u64>>) {
        let pending = {
            let mut map = dropped
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if map.is_empty() {
                return;
            }
            std::mem::take(&mut *map)
        };
        let timestamp = now_ms();
        self.dropped
            .extend(pending.into_iter().map(|(id, dropped)| LogDroppedEntry {
                id,
                dropped,
                timestamp,
            }));
    }

    fn take(&mut self) -> Option<LogBatchPayload> {
        if self.entries.is_empty() && self.dropped.is_empty() {
            return None;
        }
        Some(LogBatchPayload {
            entries: std::mem::take(&mut self.entries),
            dropped: if self.dropped.is_empty() {
                None
            } else {
                Some(std::mem::take(&mut self.dropped))
            },
        })
    }
}

pub(crate) fn emit_config_reload<R: Runtime>(
    app: &AppHandle<R>,
    path: &Path,
    error: Option<BackgroundError>,
) {
    let payload = ConfigReloadPayload {
        path: path.display().to_string(),
        ok: error.is_none(),
        error,
        at: now_ms(),
    };
    let _ = app.emit("background://config", payload);
}

/// Tauri event sink with a bounded, best-effort log path.
pub(crate) struct TauriEventSink<R: Runtime> {
    app: AppHandle<R>,
    log_tx: mpsc::Sender<ServiceEvent>,
    dropped: Arc<Mutex<HashMap<ServiceId, u64>>>,
}

impl<R: Runtime> TauriEventSink<R> {
    pub(crate) fn new(app: AppHandle<R>, log_batch_ms: u64, log_batch_max: usize) -> Self {
        let (log_tx, mut log_rx) = mpsc::channel(LOG_CHANNEL_CAPACITY);
        let dropped = Arc::new(Mutex::new(HashMap::new()));
        let app_task = app.clone();
        let dropped_task = dropped.clone();

        tauri::async_runtime::spawn(async move {
            if log_batch_ms == 0 {
                while let Some(event) = log_rx.recv().await {
                    emit_event(&app_task, event);
                    emit_pending_dropped(&app_task, &dropped_task);
                }
                return;
            }

            let period = Duration::from_millis(log_batch_ms.max(1));
            let mut ticker = tokio::time::interval(period);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut batch = LogBatchBuffer::new(log_batch_max);

            loop {
                tokio::select! {
                    event = log_rx.recv() => {
                        match event {
                            Some(event) => {
                                batch.push(event);
                                batch.collect_dropped(&dropped_task);
                                if batch.is_full()
                                    && let Some(payload) = batch.take()
                                {
                                    emit_log_batch(&app_task, payload);
                                }
                            }
                            None => {
                                batch.collect_dropped(&dropped_task);
                                if let Some(payload) = batch.take() {
                                    emit_log_batch(&app_task, payload);
                                }
                                break;
                            }
                        }
                    }
                    _ = ticker.tick() => {
                        batch.collect_dropped(&dropped_task);
                        if let Some(payload) = batch.take() {
                            emit_log_batch(&app_task, payload);
                        }
                    }
                }
            }
        });

        Self {
            app,
            log_tx,
            dropped,
        }
    }
}

impl<R: Runtime> EventSink for TauriEventSink<R> {
    fn emit(&self, event: ServiceEvent) {
        match event {
            ServiceEvent::Log { .. } => {
                let id = match &event {
                    ServiceEvent::Log { id, .. } => id.clone(),
                    _ => unreachable!(),
                };
                if self.log_tx.try_send(event).is_err() {
                    let mut dropped = self
                        .dropped
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    *dropped.entry(id).or_insert(0) += 1;
                }
            }
            other => emit_event(&self.app, other),
        }
    }
}

/// Records log lines before forwarding to the Tauri event channel, so the
/// bounded in-memory history does not lose lines when the frontend is slow.
pub(crate) struct RecordingEventSink<R: Runtime> {
    inner: TauriEventSink<R>,
    logs: Arc<LogBuffer>,
    history: Arc<HistoryBuffer>,
    redactor: Arc<Redactor>,
}

impl<R: Runtime> RecordingEventSink<R> {
    pub(crate) fn new(
        app: AppHandle<R>,
        logs: Arc<LogBuffer>,
        history: Arc<HistoryBuffer>,
        redactor: Arc<Redactor>,
        log_batch_ms: u64,
        log_batch_max: usize,
    ) -> Self {
        Self {
            inner: TauriEventSink::new(app, log_batch_ms, log_batch_max),
            logs,
            history,
            redactor,
        }
    }
}

impl<R: Runtime> EventSink for RecordingEventSink<R> {
    fn emit(&self, mut event: ServiceEvent) {
        if let ServiceEvent::Log { line, .. } = &mut event {
            *line = self.redactor.redact(line);
        }
        if let ServiceEvent::Log {
            id,
            stream,
            line,
            timestamp,
        } = &mut event
        {
            // `record` may advance the timestamp to keep it strictly
            // increasing; emit the stored value so live events and cursor
            // queries agree.
            *timestamp = self.logs.record(ServiceLog {
                id: id.clone(),
                stream: *stream,
                line: line.clone(),
                timestamp: *timestamp,
            });
        } else {
            self.history.record_from_event(&event);
        }
        self.inner.emit(event);
    }
}

fn emit_pending_dropped<R: Runtime>(app: &AppHandle<R>, dropped: &Mutex<HashMap<ServiceId, u64>>) {
    let pending = {
        let mut map = dropped
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if map.is_empty() {
            return;
        }
        std::mem::take(&mut *map)
    };
    for (id, dropped) in pending {
        emit_event(app, ServiceEvent::LogDropped { id, dropped });
    }
}

fn emit_log_batch<R: Runtime>(app: &AppHandle<R>, payload: LogBatchPayload) {
    let _ = app.emit("background://log-batch", payload);
}

fn emit_event<R: Runtime>(app: &AppHandle<R>, event: ServiceEvent) {
    match event {
        ServiceEvent::Status { snapshot } => {
            let _ = app.emit("background://status", StatusPayload { snapshot });
        }
        ServiceEvent::Health {
            id,
            health,
            message,
            checked_at,
        } => {
            let _ = app.emit(
                "background://health",
                HealthPayload {
                    id,
                    health,
                    message,
                    checked_at,
                },
            );
        }
        ServiceEvent::Readiness {
            id,
            readiness,
            message,
            checked_at,
        } => {
            let _ = app.emit(
                "background://readiness",
                ReadinessPayload {
                    id,
                    readiness,
                    message,
                    checked_at,
                },
            );
        }
        ServiceEvent::Log {
            id,
            stream,
            line,
            timestamp,
        } => {
            let _ = app.emit(
                "background://log",
                LogPayload {
                    id,
                    stream: Some(stream),
                    line: Some(line),
                    dropped: None,
                    timestamp,
                },
            );
        }
        ServiceEvent::LogDropped { id, dropped } => {
            let _ = app.emit(
                "background://log",
                LogPayload {
                    id,
                    stream: None,
                    line: None,
                    dropped: Some(dropped),
                    timestamp: now_ms(),
                },
            );
        }
        ServiceEvent::Restart {
            id,
            attempt,
            delay_ms,
            next_restart_at,
            reason,
        } => {
            let _ = app.emit(
                "background://restart",
                RestartPayload {
                    id,
                    attempt,
                    delay_ms,
                    next_restart_at,
                    reason,
                },
            );
        }
        ServiceEvent::Exit {
            id,
            exit,
            will_restart,
        } => {
            let _ = app.emit(
                "background://exit",
                ExitPayload {
                    id,
                    exit,
                    will_restart,
                },
            );
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Mutex;

    use super::*;

    fn log(id: &str, line: &str, timestamp: u64) -> ServiceEvent {
        ServiceEvent::Log {
            id: ServiceId::new(id),
            stream: LogStream::Stdout,
            line: line.into(),
            timestamp,
        }
    }

    #[test]
    fn log_batch_flushes_at_capacity_and_includes_dropped_counts() {
        let dropped_map = Mutex::new(HashMap::new());
        dropped_map.lock().unwrap().insert(ServiceId::new("svc"), 3);

        let mut batch = LogBatchBuffer::new(2);
        batch.push(log("svc", "one", 1));
        assert!(!batch.is_full());
        batch.push(log("svc", "two", 2));
        assert!(batch.is_full());

        batch.collect_dropped(&dropped_map);
        let payload = batch.take().expect("batch should flush");
        assert_eq!(payload.entries.len(), 2);
        assert_eq!(payload.entries[0].line, "one");
        assert_eq!(payload.entries[1].line, "two");

        let dropped = payload.dropped.expect("dropped counts");
        assert_eq!(dropped.len(), 1);
        assert_eq!(dropped[0].id.as_str(), "svc");
        assert_eq!(dropped[0].dropped, 3);
        assert!(dropped_map.lock().unwrap().is_empty());
    }

    #[test]
    fn log_batch_take_is_empty_without_entries_or_drops() {
        let mut batch = LogBatchBuffer::new(4);
        assert!(batch.take().is_none());
    }
}
