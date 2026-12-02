use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::core::state::HealthStatus;

/// What should happen after a service run ends.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum RestartPolicy {
    Never,
    OnFailure,
    Always,
    OnUnhealthy,
}

/// Why the supervisor is considering a restart.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum RestartReason {
    StartFailed,
    AbnormalExit,
    CleanExit,
    HealthFailure,
    PreflightFailed,
    ManualStop,
    Killed,
}

impl RestartPolicy {
    pub fn should_restart(self, reason: RestartReason) -> bool {
        use RestartReason::*;

        match self {
            Self::Never => false,
            Self::OnFailure => matches!(reason, StartFailed | AbnormalExit),
            Self::Always => matches!(
                reason,
                StartFailed | AbnormalExit | CleanExit | HealthFailure
            ),
            Self::OnUnhealthy => matches!(reason, HealthFailure),
        }
    }
}

/// Exponential backoff with bounded jitter.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BackoffPolicy {
    pub initial: Duration,
    pub multiplier: f64,
    pub max: Duration,
    pub jitter: f64,
}

impl Default for BackoffPolicy {
    fn default() -> Self {
        Self {
            initial: Duration::from_millis(500),
            multiplier: 2.0,
            max: Duration::from_secs(30),
            jitter: 0.2,
        }
    }
}

impl BackoffPolicy {
    /// Base delay for a 1-based restart attempt, capped at `max`.
    pub fn delay_for_attempt(&self, attempt: u32) -> Duration {
        let exponent = attempt.max(1).saturating_sub(1);
        let factor = self.multiplier.max(1.0).powi(exponent as i32);
        let secs = self.initial.as_secs_f64() * factor;
        Duration::from_secs_f64(secs.min(self.max.as_secs_f64()))
    }

    /// Apply jitter with a factor in `[-1, 1]`; out-of-range factors are clamped.
    pub fn jittered_delay(&self, attempt: u32, factor: f64) -> Duration {
        let base = self.delay_for_attempt(attempt).as_secs_f64();
        let jitter = self.jitter.clamp(0.0, 1.0);
        let factor = factor.clamp(-1.0, 1.0);
        let secs = (base * (1.0 + jitter * factor)).max(0.0);
        Duration::from_secs_f64(secs)
    }
}

/// Health check thresholds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HealthPolicy {
    pub failure_threshold: u32,
    pub success_threshold: u32,
}

impl Default for HealthPolicy {
    fn default() -> Self {
        Self {
            failure_threshold: 3,
            success_threshold: 1,
        }
    }
}

/// Stateful application of `HealthPolicy` thresholds.
#[derive(Debug, Clone)]
pub struct HealthTracker {
    policy: HealthPolicy,
    status: HealthStatus,
    consecutive_failures: u32,
    consecutive_successes: u32,
}

impl HealthTracker {
    pub fn new(policy: HealthPolicy) -> Self {
        Self {
            policy,
            status: HealthStatus::Unknown,
            consecutive_failures: 0,
            consecutive_successes: 0,
        }
    }

    /// Creates a tracker for a service whose startup probe already succeeded.
    ///
    /// The lifecycle is `healthy` at this point, so the tracker starts in the
    /// same state; otherwise the first periodic probe would look like an
    /// `Unknown -> Healthy` transition and emit a redundant event.
    pub fn new_healthy(policy: HealthPolicy) -> Self {
        Self {
            policy,
            status: HealthStatus::Healthy,
            consecutive_failures: 0,
            consecutive_successes: policy.success_threshold.max(1),
        }
    }

    pub fn policy(&self) -> HealthPolicy {
        self.policy
    }

    pub fn status(&self) -> HealthStatus {
        self.status
    }

    pub fn on_success(&mut self) -> HealthStatus {
        self.consecutive_failures = 0;
        self.consecutive_successes = self.consecutive_successes.saturating_add(1);

        let threshold = self.policy.success_threshold.max(1);
        if self.consecutive_successes >= threshold {
            self.status = HealthStatus::Healthy;
        }

        self.status
    }

    pub fn on_failure(&mut self) -> HealthStatus {
        self.consecutive_successes = 0;
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);

        let threshold = self.policy.failure_threshold.max(1);
        if self.consecutive_failures >= threshold {
            self.status = HealthStatus::Unhealthy;
        }

        self.status
    }

    pub fn reset(&mut self) {
        self.status = HealthStatus::Unknown;
        self.consecutive_failures = 0;
        self.consecutive_successes = 0;
    }
}

/// Graceful and forced shutdown budgets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShutdownPolicy {
    pub graceful_timeout: Duration,
    pub force_timeout: Duration,
}

impl Default for ShutdownPolicy {
    fn default() -> Self {
        Self {
            graceful_timeout: Duration::from_secs(5),
            force_timeout: Duration::from_secs(2),
        }
    }
}
