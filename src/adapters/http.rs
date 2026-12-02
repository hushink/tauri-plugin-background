use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use axum::{Router, routing::get};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::core::error::{BackgroundError, ErrorCode};
use crate::core::running::{RunningInfo, RunningService, StopMode};
use crate::core::service::{Service, ServiceContext, ServiceMeta};
use crate::core::spec::ServiceSpec;
use crate::core::state::{ExitReason, ServiceExit};

type RouterFn = Arc<dyn Fn() -> Router + Send + Sync>;

/// Builder for an in-process axum HTTP server.
pub struct HttpServiceBuilder {
    meta: ServiceMeta,
    bind: SocketAddr,
    router: Option<RouterFn>,
    health_route: Option<String>,
    auto_start: bool,
}

impl HttpServiceBuilder {
    pub fn new(meta: ServiceMeta, bind: SocketAddr) -> Self {
        Self {
            meta,
            bind,
            router: None,
            health_route: Some("/health".into()),
            auto_start: false,
        }
    }

    /// Router factory called on every start, so each run gets fresh state.
    pub fn router<F>(mut self, router: F) -> Self
    where
        F: Fn() -> Router + Send + Sync + 'static,
    {
        self.router = Some(Arc::new(router));
        self
    }

    pub fn health_route(mut self, path: impl Into<String>) -> Self {
        self.health_route = Some(path.into());
        self
    }

    /// Disable the default `/health` route (useful if the router defines it).
    pub fn without_health_route(mut self) -> Self {
        self.health_route = None;
        self
    }

    pub fn auto_start(mut self, auto_start: bool) -> Self {
        self.auto_start = auto_start;
        self
    }

    pub fn build(self) -> ServiceSpec {
        let service = HttpService {
            meta: self.meta,
            bind: self.bind,
            router: self.router,
            health_route: self.health_route,
        };
        ServiceSpec::new(Arc::new(service)).with_auto_start(self.auto_start)
    }
}

struct HttpService {
    meta: ServiceMeta,
    bind: SocketAddr,
    router: Option<RouterFn>,
    health_route: Option<String>,
}

#[async_trait]
impl Service for HttpService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        _ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        let mut app = match &self.router {
            Some(router) => router(),
            None => Router::new(),
        };

        if let Some(path) = &self.health_route {
            app = app.route(path, get(|| async { "ok" }));
        }

        let listener = TcpListener::bind(self.bind).await.map_err(|error| {
            BackgroundError::new(
                ErrorCode::StartFailed,
                format!("failed to bind {}: {error}", self.bind),
            )
            .with_service_id(self.meta.id.clone())
        })?;

        let addr = listener.local_addr().map_err(|error| {
            BackgroundError::new(
                ErrorCode::StartFailed,
                format!("failed to read bound address: {error}"),
            )
            .with_service_id(self.meta.id.clone())
        })?;

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        Ok(Box::new(HttpRunning {
            shutdown_tx: Some(shutdown_tx),
            handle,
            alive: Arc::new(AtomicBool::new(true)),
            info: RunningInfo {
                pid: None,
                started_at: Some(now_ms()),
                metrics: Some(serde_json::json!({ "addr": addr.to_string() })),
                alive: true,
            },
        }))
    }
}

struct HttpRunning {
    shutdown_tx: Option<oneshot::Sender<()>>,
    handle: JoinHandle<Result<(), std::io::Error>>,
    alive: Arc<AtomicBool>,
    info: RunningInfo,
}

#[async_trait]
impl RunningService for HttpRunning {
    async fn stop(&mut self, mode: StopMode) -> Result<(), BackgroundError> {
        match mode {
            StopMode::Graceful => {
                if let Some(tx) = self.shutdown_tx.take() {
                    let _ = tx.send(());
                }
                let result = (&mut self.handle).await;
                self.alive.store(false, Ordering::SeqCst);
                match result {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(error)) => Err(BackgroundError::new(
                        ErrorCode::StopFailed,
                        error.to_string(),
                    )),
                    Err(error) => Err(BackgroundError::new(
                        ErrorCode::StopFailed,
                        error.to_string(),
                    )),
                }
            }
            StopMode::Force => {
                self.handle.abort();
                let _ = (&mut self.handle).await;
                self.alive.store(false, Ordering::SeqCst);
                Ok(())
            }
        }
    }

    async fn wait(&mut self) -> ServiceExit {
        let at = now_ms();
        let result = (&mut self.handle).await;
        self.alive.store(false, Ordering::SeqCst);

        match result {
            Ok(Ok(())) => ServiceExit {
                code: None,
                signal: None,
                reason: ExitReason::Completed,
                at,
            },
            Ok(Err(_)) | Err(_) => ServiceExit {
                code: None,
                signal: None,
                reason: ExitReason::Failed,
                at,
            },
        }
    }

    fn info(&self) -> RunningInfo {
        let mut info = self.info.clone();
        info.alive = self.alive.load(Ordering::SeqCst);
        info
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
