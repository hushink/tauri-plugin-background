use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, EventSink, ExitReason, LogStream, ManagerConfig, RunningInfo, RunningService,
    Service, ServiceContext, ServiceEvent, ServiceExit, ServiceManager, ServiceMeta, ServiceSpec,
    StopMode,
};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

struct PrintSink;

impl EventSink for PrintSink {
    fn emit(&self, event: ServiceEvent) {
        if let ServiceEvent::Log { id, line, .. } = event {
            println!("[{id}] {line}");
        }
    }
}

struct CustomService {
    meta: ServiceMeta,
}

#[async_trait]
impl Service for CustomService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        let cancel = CancellationToken::new();
        let task_cancel = cancel.clone();
        let id = ctx.id.clone();
        let events = ctx.events.clone();

        let join = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(500));
            loop {
                tokio::select! {
                    _ = task_cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        events.emit(ServiceEvent::Log {
                            id: id.clone(),
                            stream: LogStream::Stdout,
                            line: "custom service tick".into(),
                            timestamp: 0,
                        });
                    }
                }
            }
            Ok(())
        });

        Ok(Box::new(CustomRunning { cancel, join }))
    }
}

struct CustomRunning {
    cancel: CancellationToken,
    join: JoinHandle<Result<(), BackgroundError>>,
}

#[async_trait]
impl RunningService for CustomRunning {
    async fn stop(&mut self, mode: StopMode) -> Result<(), BackgroundError> {
        self.cancel.cancel();
        if matches!(mode, StopMode::Force) {
            self.join.abort();
        }
        let _ = (&mut self.join).await;
        Ok(())
    }

    async fn wait(&mut self) -> ServiceExit {
        match (&mut self.join).await {
            Ok(Ok(())) => ServiceExit {
                code: None,
                signal: None,
                reason: ExitReason::Completed,
                at: 0,
            },
            Ok(Err(_)) | Err(_) => ServiceExit {
                code: None,
                signal: None,
                reason: ExitReason::Failed,
                at: 0,
            },
        }
    }

    fn info(&self) -> RunningInfo {
        RunningInfo::default()
    }
}

#[tokio::main]
async fn main() {
    let manager = ServiceManager::new(Arc::new(PrintSink), ManagerConfig::default());
    let spec = ServiceSpec::new(Arc::new(CustomService {
        meta: ServiceMeta {
            id: "custom-demo".into(),
            name: "Custom service".into(),
            kind: "custom".into(),
            description: Some("A hand-written Service + RunningService".into()),
            tags: vec!["example".into()],
        },
    }));

    manager
        .register(spec)
        .await
        .expect("register custom service");
    manager.start("custom-demo").await.expect("start");
    tokio::time::sleep(Duration::from_secs(2)).await;
    let stopped = manager.stop("custom-demo").await.expect("stop");
    println!("stopped: {:?}", stopped.snapshot.phase);
    manager.shutdown().await;
}
