use crate::core::error::BackgroundError;
use crate::core::policy::RestartReason;
use crate::core::service::ServiceMeta;
use crate::core::state::{ExitReason, HealthStatus, ServiceExit, ServicePhase, ServiceSnapshot};

/// What the supervisor should do when `start` is requested.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartDecision {
    Start,
    AlreadyStarting,
    AlreadyRunning,
    Busy,
}

/// What the supervisor should do when `stop` is requested.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopDecision {
    Stop,
    AlreadyStopping,
    AlreadyStopped,
}

/// What the supervisor should do when `kill` is requested.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KillDecision {
    Kill,
    AlreadyStopped,
}

/// Pure lifecycle state owned by one service supervisor.
///
/// The actor owns the async work (preflight, probes, timers); this type only
/// owns phase/health transitions and the data needed for snapshots.
#[derive(Debug, Clone)]
pub struct LifecycleState {
    meta: ServiceMeta,
    auto_start: bool,
    phase: ServicePhase,
    health: HealthStatus,
    restart_attempt: u32,
    restart_count: u32,
    next_restart_at: Option<u64>,
    last_error: Option<BackgroundError>,
    exit: Option<ServiceExit>,
    started_at: Option<u64>,
    pid: Option<u32>,
    metrics: Option<serde_json::Value>,
}

impl LifecycleState {
    pub fn new(meta: ServiceMeta, auto_start: bool) -> Self {
        Self {
            meta,
            auto_start,
            phase: ServicePhase::Stopped,
            health: HealthStatus::Unknown,
            restart_attempt: 0,
            restart_count: 0,
            next_restart_at: None,
            last_error: None,
            exit: None,
            started_at: None,
            pid: None,
            metrics: None,
        }
    }

    pub fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    pub fn auto_start(&self) -> bool {
        self.auto_start
    }

    pub fn phase(&self) -> ServicePhase {
        self.phase
    }

    pub fn health(&self) -> HealthStatus {
        self.health
    }

    pub fn restart_attempt(&self) -> u32 {
        self.restart_attempt
    }

    /// Cumulative restarts since registration; never reset by stop/start.
    pub fn restart_count(&self) -> u32 {
        self.restart_count
    }

    /// Records a manual restart initiated by the supervisor.
    pub fn note_restart(&mut self) {
        self.restart_count = self.restart_count.saturating_add(1);
    }

    pub fn next_restart_at(&self) -> Option<u64> {
        self.next_restart_at
    }

    pub fn last_error(&self) -> Option<&BackgroundError> {
        self.last_error.as_ref()
    }

    pub fn exit(&self) -> Option<&ServiceExit> {
        self.exit.as_ref()
    }

    pub fn started_at(&self) -> Option<u64> {
        self.started_at
    }

    pub fn pid(&self) -> Option<u32> {
        self.pid
    }

    pub fn metrics(&self) -> Option<&serde_json::Value> {
        self.metrics.as_ref()
    }

    pub fn begin_start(&mut self) -> StartDecision {
        match self.phase {
            ServicePhase::Stopped | ServicePhase::Failed | ServicePhase::Restarting => {
                self.reset_for_start();
                self.phase = ServicePhase::Starting;
                StartDecision::Start
            }
            ServicePhase::Starting => StartDecision::AlreadyStarting,
            ServicePhase::Running => StartDecision::AlreadyRunning,
            ServicePhase::Stopping => StartDecision::Busy,
        }
    }

    pub fn begin_stop(&mut self) -> StopDecision {
        match self.phase {
            ServicePhase::Starting | ServicePhase::Running | ServicePhase::Restarting => {
                self.phase = ServicePhase::Stopping;
                self.next_restart_at = None;
                StopDecision::Stop
            }
            ServicePhase::Stopping => StopDecision::AlreadyStopping,
            ServicePhase::Stopped | ServicePhase::Failed => StopDecision::AlreadyStopped,
        }
    }

    pub fn begin_kill(&mut self) -> KillDecision {
        match self.phase {
            ServicePhase::Stopped | ServicePhase::Failed => KillDecision::AlreadyStopped,
            ServicePhase::Starting
            | ServicePhase::Running
            | ServicePhase::Stopping
            | ServicePhase::Restarting => {
                self.phase = ServicePhase::Stopping;
                self.next_restart_at = None;
                KillDecision::Kill
            }
        }
    }

    /// Record that the backend produced a running handle.
    pub fn launch_succeeded(&mut self, pid: Option<u32>, started_at_ms: u64) {
        if self.phase == ServicePhase::Starting {
            self.pid = pid;
            self.started_at = Some(started_at_ms);
        }
    }

    /// Startup probe passed; the service is now ready.
    pub fn startup_healthy(&mut self) {
        if self.phase == ServicePhase::Starting {
            self.phase = ServicePhase::Running;
            self.health = HealthStatus::Healthy;
            self.last_error = None;
            self.next_restart_at = None;
            self.exit = None;
        }
    }

    /// Startup probe failed, or the backend could not start.
    pub fn startup_failed(&mut self, error: BackgroundError) {
        self.fail_without_exit(error);
    }

    /// The backend's `start` failed before producing a handle.
    pub fn start_failed(&mut self, error: BackgroundError) {
        self.fail_without_exit(error);
    }

    /// A running handle finished unexpectedly.
    ///
    /// Returns the restart reason. `Stopping`/`Stopped`/`Failed`/`Restarting`
    /// are ignored and reported as `ManualStop`; the actor uses `finish_stop`
    /// for intentional stops.
    pub fn run_exited(&mut self, exit: ServiceExit) -> RestartReason {
        let reason = match self.phase {
            ServicePhase::Starting => RestartReason::AbnormalExit,
            ServicePhase::Running => {
                if exit.reason == ExitReason::Completed
                    || (exit.reason == ExitReason::Exited && exit.code == Some(0))
                {
                    RestartReason::CleanExit
                } else {
                    RestartReason::AbnormalExit
                }
            }
            ServicePhase::Stopping => {
                self.finish_stop(exit);
                return RestartReason::ManualStop;
            }
            ServicePhase::Stopped | ServicePhase::Failed | ServicePhase::Restarting => {
                return RestartReason::ManualStop;
            }
        };

        self.exit = Some(exit);
        self.health = HealthStatus::Unknown;
        self.pid = None;
        self.started_at = None;
        self.metrics = None;
        self.next_restart_at = None;

        match reason {
            RestartReason::CleanExit => {
                self.phase = ServicePhase::Stopped;
                self.last_error = None;
            }
            _ => {
                self.phase = ServicePhase::Failed;
            }
        }

        reason
    }

    /// Intentional stop (manual or kill) finished.
    pub fn finish_stop(&mut self, exit: ServiceExit) {
        self.phase = ServicePhase::Stopped;
        self.health = HealthStatus::Unknown;
        self.exit = Some(exit);
        self.pid = None;
        self.started_at = None;
        self.metrics = None;
        self.next_restart_at = None;
        self.restart_attempt = 0;
        self.last_error = None;
    }

    /// Forced shutdown could not finish.
    pub fn force_stop_failed(&mut self, error: BackgroundError) {
        self.phase = ServicePhase::Failed;
        self.health = HealthStatus::Unknown;
        self.last_error = Some(error);
        self.next_restart_at = None;
    }

    /// Enter the backoff wait between attempts.
    pub fn schedule_restart(
        &mut self,
        attempt: u32,
        next_restart_at_ms: u64,
        error: Option<BackgroundError>,
    ) {
        self.phase = ServicePhase::Restarting;
        self.health = HealthStatus::Unknown;
        self.restart_attempt = attempt;
        self.next_restart_at = Some(next_restart_at_ms);
        self.pid = None;
        self.started_at = None;
        self.metrics = None;
        if let Some(error) = error {
            self.last_error = Some(error);
        }
    }

    /// The backoff wait ended and a new attempt begins.
    pub fn restart_begun(&mut self) {
        self.restart_count = self.restart_count.saturating_add(1);
        self.phase = ServicePhase::Starting;
        self.health = HealthStatus::Unknown;
        self.next_restart_at = None;
        self.exit = None;
        self.pid = None;
        self.started_at = None;
        self.metrics = None;
    }

    /// Apply a health observation. Returns `false` when not running.
    pub fn health_changed(&mut self, status: HealthStatus) -> bool {
        if self.phase != ServicePhase::Running {
            return false;
        }
        self.health = status;
        true
    }

    pub fn set_last_error(&mut self, error: BackgroundError) {
        self.last_error = Some(error);
    }

    pub fn set_metrics(&mut self, metrics: Option<serde_json::Value>) {
        self.metrics = metrics;
    }

    /// A run stayed up long enough to reset the consecutive restart budget.
    pub fn mark_stable(&mut self) {
        self.restart_attempt = 0;
        self.next_restart_at = None;
        self.last_error = None;
    }

    pub fn snapshot(&self, now_ms: u64) -> ServiceSnapshot {
        ServiceSnapshot {
            meta: self.meta.clone(),
            phase: self.phase,
            health: self.health,
            auto_start: self.auto_start,
            pid: self.pid,
            started_at: self.started_at,
            uptime_ms: self
                .started_at
                .map(|started_at| now_ms.saturating_sub(started_at)),
            last_error: self.last_error.clone(),
            restart_attempt: self.restart_attempt,
            next_restart_at: self.next_restart_at,
            exit: self.exit.clone(),
            metrics: self.metrics.clone(),
        }
    }

    fn reset_for_start(&mut self) {
        self.health = HealthStatus::Unknown;
        self.restart_attempt = 0;
        self.next_restart_at = None;
        self.last_error = None;
        self.exit = None;
        self.started_at = None;
        self.pid = None;
        self.metrics = None;
    }

    fn fail_without_exit(&mut self, error: BackgroundError) {
        self.phase = ServicePhase::Failed;
        self.health = HealthStatus::Unknown;
        self.last_error = Some(error);
        self.exit = None;
        self.pid = None;
        self.started_at = None;
        self.metrics = None;
        self.next_restart_at = None;
    }
}
