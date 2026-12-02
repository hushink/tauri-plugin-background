use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::core::error::{BackgroundError, ErrorCode};
use crate::core::events::EventSink;
use crate::core::future::BoxFuture;
use crate::core::running::{RunningInfo, RunningService, StopMode};
use crate::core::service::{Service, ServiceContext, ServiceId, ServiceMeta};
use crate::core::spec::ServiceSpec;
use crate::core::state::{ExitReason, ServiceExit};
use crate::core::typed::ServiceKey;

/// Runtime context handed to a task closure.
pub struct TaskContext {
    pub id: ServiceId,
    pub meta: ServiceMeta,
    pub cancel: CancellationToken,
    pub events: Arc<dyn EventSink>,
    service: ServiceContext,
}

impl TaskContext {
    /// Full service context, including the typed registry and the shared
    /// registry path.
    pub fn service(&self) -> &ServiceContext {
        &self.service
    }

    /// Publishes a typed client/handle for this service. See
    /// [`ServiceContext::provide`].
    pub fn provide<T>(&self, key: &ServiceKey<T>, value: Arc<T>) -> Result<(), BackgroundError>
    where
        T: Send + Sync + 'static,
    {
        self.service.provide(key, value)
    }

    /// Publishes a typed value without a compile-time key. See
    /// [`ServiceContext::provide_service`].
    pub fn provide_service<T>(&self, value: Arc<T>) -> Result<(), BackgroundError>
    where
        T: Send + Sync + 'static,
    {
        self.service.provide_service(value)
    }

    /// Path to the shared-service registry, when one is active.
    pub fn shared_registry_path(&self) -> Option<&Path> {
        self.service.shared_registry_path.as_deref()
    }
}

type TaskFn =
    Arc<dyn Fn(TaskContext) -> BoxFuture<'static, Result<(), BackgroundError>> + Send + Sync>;

/// Builder for in-process async task services.
pub struct TaskServiceBuilder {
    meta: ServiceMeta,
    task: Option<TaskFn>,
    auto_start: bool,
}

impl TaskServiceBuilder {
    pub fn new(meta: ServiceMeta) -> Self {
        Self {
            meta,
            task: None,
            auto_start: false,
        }
    }

    pub fn task<F, Fut>(mut self, task: F) -> Self
    where
        F: Fn(TaskContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), BackgroundError>> + Send + 'static,
    {
        self.task = Some(Arc::new(move |ctx| Box::pin(task(ctx))));
        self
    }

    pub fn auto_start(mut self, auto_start: bool) -> Self {
        self.auto_start = auto_start;
        self
    }

    pub fn build(self) -> Result<ServiceSpec, BackgroundError> {
        let task = self.task.ok_or_else(|| {
            BackgroundError::new(
                ErrorCode::InvalidConfig,
                "TaskServiceBuilder requires a task closure",
            )
            .with_service_id(self.meta.id.clone())
        })?;

        let service = Arc::new(TaskService {
            meta: self.meta,
            task,
        });
        Ok(ServiceSpec::new(service).with_auto_start(self.auto_start))
    }
}

struct TaskService {
    meta: ServiceMeta,
    task: TaskFn,
}

#[async_trait]
impl Service for TaskService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        let cancel = CancellationToken::new();
        let task_ctx = TaskContext {
            id: ctx.id.clone(),
            meta: ctx.meta.clone(),
            cancel: cancel.clone(),
            events: ctx.events.clone(),
            service: ctx.clone(),
        };
        let future = (self.task)(task_ctx);
        let join = tokio::spawn(future);
        Ok(Box::new(TaskRunning { cancel, join }))
    }
}

struct TaskRunning {
    cancel: CancellationToken,
    join: JoinHandle<Result<(), BackgroundError>>,
}

#[async_trait]
impl RunningService for TaskRunning {
    async fn stop(&mut self, mode: StopMode) -> Result<(), BackgroundError> {
        self.cancel.cancel();

        match mode {
            StopMode::Graceful => {
                let _ = (&mut self.join).await;
            }
            StopMode::Force => {
                self.join.abort();
                let _ = (&mut self.join).await;
            }
        }
        Ok(())
    }

    async fn wait(&mut self) -> ServiceExit {
        let at = now_ms();
        match (&mut self.join).await {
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
        RunningInfo::default()
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
