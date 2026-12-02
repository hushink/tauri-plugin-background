use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::core::future::BoxFuture;
use crate::core::policy::HealthPolicy;
use crate::core::running::RunningInfo;
use crate::core::service::{ServiceId, ServiceMeta};
use crate::core::state::HealthStatus;

#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HealthReport {
    pub status: HealthStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Unix timestamp in milliseconds.
    #[cfg_attr(test, ts(type = "number"))]
    pub checked_at: u64,
}

impl HealthReport {
    pub fn healthy(checked_at: u64) -> Self {
        Self {
            status: HealthStatus::Healthy,
            message: None,
            checked_at,
        }
    }

    pub fn unhealthy(message: impl Into<String>, checked_at: u64) -> Self {
        Self {
            status: HealthStatus::Unhealthy,
            message: Some(message.into()),
            checked_at,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct HealthContext {
    pub id: ServiceId,
    pub meta: ServiceMeta,
    pub running: RunningInfo,
}

/// A composable liveness/startup probe.
pub trait HealthProbe: Send + Sync + 'static {
    fn name(&self) -> &str;

    fn check<'a>(&'a self, ctx: &'a HealthContext) -> BoxFuture<'a, HealthReport>;
}

/// Closure-backed health probe.
pub struct FnHealthProbe<F> {
    name: String,
    check: F,
}

impl<F> FnHealthProbe<F> {
    pub fn new(name: impl Into<String>, check: F) -> Self {
        Self {
            name: name.into(),
            check,
        }
    }
}

impl<F, Fut> HealthProbe for FnHealthProbe<F>
where
    F: Fn(HealthContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = HealthReport> + Send + 'static,
{
    fn name(&self) -> &str {
        &self.name
    }

    fn check<'a>(&'a self, ctx: &'a HealthContext) -> BoxFuture<'a, HealthReport> {
        let ctx = ctx.clone();
        Box::pin((self.check)(ctx))
    }
}

pub fn health_probe_fn<F, Fut>(name: impl Into<String>, check: F) -> FnHealthProbe<F>
where
    F: Fn(HealthContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = HealthReport> + Send + 'static,
{
    FnHealthProbe::new(name, check)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HealthTiming {
    pub startup_timeout: Duration,
    pub startup_interval: Duration,
    pub interval: Duration,
    pub timeout: Duration,
}

impl Default for HealthTiming {
    fn default() -> Self {
        Self {
            startup_timeout: Duration::from_secs(30),
            startup_interval: Duration::from_secs(1),
            interval: Duration::from_secs(10),
            timeout: Duration::from_secs(3),
        }
    }
}

#[derive(Clone)]
pub struct HealthSpec {
    /// Liveness probe. Also drives startup when no dedicated startup probe is
    /// configured.
    pub probe: Arc<dyn HealthProbe>,
    startup_probe: Option<Arc<dyn HealthProbe>>,
    readiness_probe: Option<Arc<dyn HealthProbe>>,
    pub policy: HealthPolicy,
    pub timing: HealthTiming,
}

impl HealthSpec {
    pub fn new(probe: Arc<dyn HealthProbe>) -> Self {
        Self {
            probe,
            startup_probe: None,
            readiness_probe: None,
            policy: HealthPolicy::default(),
            timing: HealthTiming::default(),
        }
    }

    /// Uses a dedicated probe while the service is starting. Without one, the
    /// liveness probe is used.
    pub fn with_startup_probe(mut self, probe: Arc<dyn HealthProbe>) -> Self {
        self.startup_probe = Some(probe);
        self
    }

    /// Uses a dedicated probe to gate dependents (`healthyDependencies`).
    /// Without one, readiness follows the liveness status.
    pub fn with_readiness_probe(mut self, probe: Arc<dyn HealthProbe>) -> Self {
        self.readiness_probe = Some(probe);
        self
    }

    /// Probe used while starting the service.
    pub fn startup_probe(&self) -> &Arc<dyn HealthProbe> {
        self.startup_probe.as_ref().unwrap_or(&self.probe)
    }

    /// Optional dedicated readiness probe.
    pub fn readiness_probe(&self) -> Option<&Arc<dyn HealthProbe>> {
        self.readiness_probe.as_ref()
    }
}
