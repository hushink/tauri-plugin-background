#![cfg(feature = "tracing")]

use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, EventSink, ManagerConfig, RunningService, ServiceBuilder, ServiceContext,
    ServiceEvent, ServiceManager, ServiceMeta, StopMode,
};

struct NoopSink;

impl EventSink for NoopSink {
    fn emit(&self, _event: ServiceEvent) {}
}

struct DummyRunning;

#[async_trait]
impl RunningService for DummyRunning {
    async fn stop(&mut self, _mode: StopMode) -> Result<(), BackgroundError> {
        Ok(())
    }
}

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buffer);
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn lifecycle_emits_tracing_events() {
    let captured = Captured::default();
    let writer = captured.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::INFO)
        .finish();
    let guard = tracing::subscriber::set_default(subscriber);

    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    let spec = ServiceBuilder::new(ServiceMeta::new("svc", "svc", "test"))
        .start(|_ctx: ServiceContext| async move {
            Ok(Box::new(DummyRunning) as Box<dyn RunningService>)
        })
        .build()
        .unwrap();
    manager.register(spec).await.unwrap();
    manager.start("svc").await.unwrap();
    manager.stop("svc").await.unwrap();
    drop(guard);

    let output = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    assert!(
        output.contains("service registered"),
        "tracing output: {output}"
    );
    assert!(output.contains("service ready"), "tracing output: {output}");
    assert!(
        output.contains("service stopped"),
        "tracing output: {output}"
    );
}
