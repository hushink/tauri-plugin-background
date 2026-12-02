use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior, interval_at, sleep_until, timeout};
use tokio_util::sync::CancellationToken;

use crate::core::discovery::SharedRegistry;
use crate::core::error::{BackgroundError, ErrorCode};
use crate::core::events::{EventSink, ServiceEvent};
use crate::core::health::{HealthContext, HealthProbe, HealthReport};
use crate::core::lifecycle::{KillDecision, LifecycleState, StartDecision, StopDecision};
use crate::core::metrics::{RuntimeMetrics, RuntimeMetricsHandle, ServiceMetrics};
use crate::core::policy::{RestartReason, ShutdownPolicy};
use crate::core::running::{RunningInfo, RunningService, StopMode};
use crate::core::service::{ServiceContext, ServiceId};
use crate::core::spec::ServiceSpec;
use crate::core::state::{
    CommandResult, ExitReason, HealthStatus, ServiceExit, ServicePhase, ServiceSnapshot,
    StartOutcome, StopOutcome,
};
use crate::core::typed::TypedServiceRegistry;

pub(crate) type StartReply = oneshot::Sender<Result<CommandResult<StartOutcome>, BackgroundError>>;
pub(crate) type StopReply = oneshot::Sender<Result<CommandResult<StopOutcome>, BackgroundError>>;
pub(crate) type MetricsReply = oneshot::Sender<Result<ServiceMetrics, BackgroundError>>;

pub(crate) enum Command {
    Start(StartReply),
    Stop(StopReply),
    Restart(StartReply),
    Kill(StopReply),
    Metrics(MetricsReply),
}

enum InternalEvent {
    StartReady {
        run: RunTask,
        info: RunningInfo,
        started_at_ms: u64,
    },
    StartFailed {
        reason: RestartReason,
        error: BackgroundError,
    },
    StartCancelled,
    RunExited {
        exit: ServiceExit,
    },
    RunStopFailed {
        error: BackgroundError,
    },
    HealthResult {
        report: HealthReport,
        generation: u64,
    },
    ReadinessResult {
        report: HealthReport,
        generation: u64,
    },
}

struct StartTask {
    cancel: CancellationToken,
    _join: JoinHandle<()>,
}

struct RunTask {
    stop_tx: mpsc::Sender<StopMode>,
    info: Arc<Mutex<RunningInfo>>,
    metrics: Option<RuntimeMetricsHandle>,
    _join: JoinHandle<()>,
}

/// Mutually exclusive part of a service run: no service can be starting and
/// running at the same time.
enum Execution {
    Idle,
    Starting(StartTask),
    Running(RunTask),
}

impl Execution {
    fn start_task(&self) -> Option<&StartTask> {
        match self {
            Self::Starting(task) => Some(task),
            _ => None,
        }
    }

    fn run(&self) -> Option<&RunTask> {
        match self {
            Self::Running(run) => Some(run),
            _ => None,
        }
    }
}

impl RunTask {
    async fn stop(&self, mode: StopMode) {
        let _ = self.stop_tx.send(mode).await;
    }

    fn info(&self) -> RunningInfo {
        self.info.lock().unwrap().clone()
    }

    fn metrics(&self) -> Option<RuntimeMetrics> {
        self.metrics.as_ref().map(|metrics| {
            metrics
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone()
        })
    }
}

enum Wake {
    Command(Option<Command>),
    Internal(Option<InternalEvent>),
    Health,
    Restart,
    Stable,
}

pub(crate) struct ServiceActor {
    id: ServiceId,
    spec: ServiceSpec,
    lifecycle: LifecycleState,
    events: Arc<dyn EventSink>,
    shared_registry: Option<Arc<SharedRegistry>>,
    typed_registry: Arc<TypedServiceRegistry>,
    snapshot_tx: watch::Sender<ServiceSnapshot>,
    readiness_tx: watch::Sender<HealthStatus>,
    cmd_rx: mpsc::Receiver<Command>,
    internal_tx: mpsc::UnboundedSender<InternalEvent>,
    internal_rx: mpsc::UnboundedReceiver<InternalEvent>,
    semaphore: Arc<Semaphore>,
    execution: Execution,
    pending_start: Option<StartReply>,
    pending_restart: Option<StartReply>,
    pending_stop: Option<StopReply>,
    pending_kill: Option<StopReply>,
    health_tracker: Option<HealthTrackerState>,
    health_generation: u64,
    health_in_flight: bool,
    health_deadline: Option<Instant>,
    readiness: HealthStatus,
    readiness_tracker: Option<HealthTrackerState>,
    readiness_generation: u64,
    restart_deadline: Option<Instant>,
    stable_deadline: Option<Instant>,
    health_restart_reason: Option<RestartReason>,
    early_exit: Option<ServiceExit>,
    recovery_tx: mpsc::UnboundedSender<()>,
    auto_recovery_pending: bool,
}

struct HealthTrackerState {
    tracker: crate::core::policy::HealthTracker,
}

impl ServiceActor {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        spec: ServiceSpec,
        events: Arc<dyn EventSink>,
        snapshot_tx: watch::Sender<ServiceSnapshot>,
        readiness_tx: watch::Sender<HealthStatus>,
        cmd_rx: mpsc::Receiver<Command>,
        semaphore: Arc<Semaphore>,
        shared_registry: Option<Arc<SharedRegistry>>,
        typed_registry: Arc<TypedServiceRegistry>,
        recovery_tx: mpsc::UnboundedSender<()>,
    ) -> Self {
        let meta = spec.service.meta().clone();
        let lifecycle = LifecycleState::new(meta, spec.auto_start);
        if let (Some(registry), Some(share)) = (&shared_registry, &spec.share) {
            registry.publish(share, &lifecycle.snapshot(now_ms()));
        }
        let (internal_tx, internal_rx) = mpsc::unbounded_channel();

        Self {
            id: spec.service.meta().id.clone(),
            spec,
            lifecycle,
            events,
            shared_registry,
            typed_registry,
            snapshot_tx,
            readiness_tx,
            cmd_rx,
            internal_tx,
            internal_rx,
            semaphore,
            execution: Execution::Idle,
            pending_start: None,
            pending_restart: None,
            pending_stop: None,
            pending_kill: None,
            health_tracker: None,
            health_generation: 0,
            health_in_flight: false,
            health_deadline: None,
            readiness: HealthStatus::Unknown,
            readiness_tracker: None,
            readiness_generation: 0,
            restart_deadline: None,
            stable_deadline: None,
            health_restart_reason: None,
            early_exit: None,
            recovery_tx,
            auto_recovery_pending: false,
        }
    }

    pub(crate) async fn run(mut self) {
        loop {
            let health_at = self.health_deadline;
            let restart_at = self.restart_deadline;
            let stable_at = self.stable_deadline;

            let wake = tokio::select! {
                command = self.cmd_rx.recv() => Wake::Command(command),
                event = self.internal_rx.recv() => Wake::Internal(event),
                _ = sleep_until_opt(health_at) => Wake::Health,
                _ = sleep_until_opt(restart_at) => Wake::Restart,
                _ = sleep_until_opt(stable_at) => Wake::Stable,
            };

            match wake {
                Wake::Command(Some(command)) => self.handle_command(command).await,
                Wake::Command(None) => break,
                Wake::Internal(Some(event)) => self.handle_internal(event).await,
                Wake::Internal(None) => break,
                Wake::Health => self.on_health_deadline().await,
                Wake::Restart => self.on_restart_deadline().await,
                Wake::Stable => self.on_stable_deadline(),
            }
        }
    }

    async fn handle_command(&mut self, command: Command) {
        match command {
            Command::Start(reply) => self.handle_start(reply),
            Command::Stop(reply) => self.handle_stop(reply).await,
            Command::Restart(reply) => self.handle_restart(reply).await,
            Command::Kill(reply) => self.handle_kill(reply).await,
            Command::Metrics(reply) => self.handle_metrics(reply),
        }
    }

    fn handle_metrics(&mut self, reply: MetricsReply) {
        let snapshot = self.snapshot();
        let runtime = self.execution.run().and_then(RunTask::metrics);
        let metrics = ServiceMetrics {
            id: self.id.clone(),
            phase: snapshot.phase,
            health: snapshot.health,
            pid: snapshot.pid,
            uptime_ms: snapshot.uptime_ms,
            restart_count: self.lifecycle.restart_count(),
            last_exit_code: self.lifecycle.exit().and_then(|exit| exit.code),
            cpu_percent: runtime.as_ref().and_then(|metrics| metrics.cpu_percent),
            memory_bytes: runtime.as_ref().and_then(|metrics| metrics.memory_bytes),
        };
        let _ = reply.send(Ok(metrics));
    }

    fn handle_start(&mut self, reply: StartReply) {
        match self.lifecycle.begin_start() {
            StartDecision::Start => {
                self.pending_start = Some(reply);
                self.restart_deadline = None;
                self.auto_recovery_pending = false;
                self.spawn_start();
                self.publish();
            }
            StartDecision::AlreadyStarting => {
                let snapshot = self.snapshot();
                let _ = reply.send(Ok(CommandResult {
                    outcome: StartOutcome::AlreadyStarting,
                    snapshot,
                }));
            }
            StartDecision::AlreadyRunning => {
                let snapshot = self.snapshot();
                let _ = reply.send(Ok(CommandResult {
                    outcome: StartOutcome::AlreadyRunning,
                    snapshot,
                }));
            }
            StartDecision::Busy => {
                let _ = reply.send(Err(self.error(ErrorCode::Busy, "service is stopping")));
            }
        }
    }

    async fn handle_stop(&mut self, reply: StopReply) {
        match self.lifecycle.begin_stop() {
            StopDecision::Stop => {
                self.pending_stop = Some(reply);
                self.restart_deadline = None;
                self.auto_recovery_pending = false;
                self.cancel_start(true);

                if matches!(&self.execution, Execution::Idle) {
                    self.finish_stop_immediate(ExitReason::Manual);
                } else if let Execution::Running(run) = &self.execution {
                    run.stop(StopMode::Graceful).await;
                }

                self.publish();
            }
            StopDecision::AlreadyStopping => {
                let snapshot = self.snapshot();
                let _ = reply.send(Ok(CommandResult {
                    outcome: StopOutcome::AlreadyStopped,
                    snapshot,
                }));
            }
            StopDecision::AlreadyStopped => {
                let snapshot = self.snapshot();
                let _ = reply.send(Ok(CommandResult {
                    outcome: StopOutcome::AlreadyStopped,
                    snapshot,
                }));
            }
        }
    }

    async fn handle_restart(&mut self, reply: StartReply) {
        self.auto_recovery_pending = false;
        if matches!(
            self.lifecycle.phase(),
            ServicePhase::Starting | ServicePhase::Running | ServicePhase::Restarting
        ) {
            self.lifecycle.note_restart();
        }

        if matches!(&self.execution, Execution::Starting(_)) {
            self.pending_restart = Some(reply);
            self.cancel_start(true);
            self.publish();
            return;
        }

        if let Execution::Running(run) = &self.execution {
            self.pending_restart = Some(reply);
            self.lifecycle.begin_stop();
            self.restart_deadline = None;
            run.stop(StopMode::Graceful).await;
            self.publish();
            return;
        }

        match self.lifecycle.begin_start() {
            StartDecision::Start => {
                self.pending_restart = Some(reply);
                self.restart_deadline = None;
                self.spawn_start();
                self.publish();
            }
            StartDecision::AlreadyStarting => {
                let snapshot = self.snapshot();
                let _ = reply.send(Ok(CommandResult {
                    outcome: StartOutcome::AlreadyStarting,
                    snapshot,
                }));
            }
            StartDecision::AlreadyRunning => {
                let snapshot = self.snapshot();
                let _ = reply.send(Ok(CommandResult {
                    outcome: StartOutcome::AlreadyRunning,
                    snapshot,
                }));
            }
            StartDecision::Busy => {
                let _ = reply.send(Err(self.error(ErrorCode::Busy, "service is stopping")));
            }
        }
    }

    async fn handle_kill(&mut self, reply: StopReply) {
        match self.lifecycle.begin_kill() {
            KillDecision::AlreadyStopped => {
                let snapshot = self.snapshot();
                let _ = reply.send(Ok(CommandResult {
                    outcome: StopOutcome::AlreadyStopped,
                    snapshot,
                }));
            }
            KillDecision::Kill => {
                self.pending_kill = Some(reply);
                self.restart_deadline = None;
                self.auto_recovery_pending = false;
                self.cancel_start(true);

                if matches!(&self.execution, Execution::Idle) {
                    self.finish_stop_immediate(ExitReason::Killed);
                } else if let Execution::Running(run) = &self.execution {
                    run.stop(StopMode::Force).await;
                }

                self.publish();
            }
        }
    }

    fn cancel_start(&mut self, fail_pending_start: bool) {
        if let Some(task) = self.execution.start_task() {
            task.cancel.cancel();
        }
        if fail_pending_start && let Some(reply) = self.pending_start.take() {
            let _ = reply.send(Err(self.error(ErrorCode::StartFailed, "start cancelled")));
        }
    }

    fn spawn_start(&mut self) {
        let generation = self.typed_registry.begin_generation(&self.id);
        let ctx = ServiceContext::new(self.spec.service.meta().clone(), self.events.clone())
            .with_shared_registry_path(self.spec.shared_registry_path.clone())
            .with_typed_registry(self.typed_registry.clone(), generation);
        let cancel = CancellationToken::new();
        let join = spawn_start_task(
            self.spec.clone(),
            ctx,
            self.internal_tx.clone(),
            cancel.clone(),
            self.semaphore.clone(),
        );
        self.execution = Execution::Starting(StartTask {
            cancel,
            _join: join,
        });
        self.health_deadline = None;
        self.stable_deadline = None;
    }

    async fn handle_internal(&mut self, event: InternalEvent) {
        match event {
            InternalEvent::StartReady {
                run,
                info,
                started_at_ms,
            } => self.on_start_ready(run, info, started_at_ms).await,
            InternalEvent::StartFailed { reason, error } => {
                self.on_start_failed(reason, error).await;
            }
            InternalEvent::StartCancelled => self.on_start_cancelled().await,
            InternalEvent::RunExited { exit } => self.on_run_exited(exit).await,
            InternalEvent::RunStopFailed { error } => self.on_run_stop_failed(error),
            InternalEvent::HealthResult { report, generation } => {
                self.on_health_result(report, generation).await;
            }
            InternalEvent::ReadinessResult { report, generation } => {
                self.on_readiness_result(report, generation);
            }
        }
    }

    async fn on_start_ready(&mut self, run: RunTask, info: RunningInfo, started_at_ms: u64) {
        self.execution = Execution::Idle;

        if self.lifecycle.phase() != ServicePhase::Starting {
            run.stop(StopMode::Force).await;
            return;
        }

        if self.pending_stop.is_some() || self.pending_kill.is_some() {
            self.execution = Execution::Running(run);
            if let Some(run) = self.execution.run() {
                run.stop(StopMode::Force).await;
            }
            self.publish();
            return;
        }

        if let Some(exit) = self.early_exit.take() {
            if run.info().alive {
                run.stop(StopMode::Force).await;
            }
            let error = self.error(
                ErrorCode::StartFailed,
                format!("service exited during startup ({:?})", exit.reason),
            );
            let reason = self.lifecycle.run_exited(exit.clone());
            self.lifecycle.set_last_error(error.clone());
            let next_attempt = self.lifecycle.restart_attempt().saturating_add(1);
            let will_restart =
                self.spec.restart.should_restart(reason) && next_attempt <= self.spec.max_attempts;
            self.publish();
            self.events.emit(ServiceEvent::Exit {
                id: self.id.clone(),
                exit,
                will_restart,
            });
            self.handle_failure(reason, error).await;
            return;
        }

        self.lifecycle.launch_succeeded(info.pid, started_at_ms);
        self.lifecycle.set_metrics(info.metrics.clone());
        self.lifecycle.startup_healthy();
        self.execution = Execution::Running(run);
        #[cfg(feature = "tracing")]
        tracing::info!(service = %self.id, "service ready");

        if let Some(health) = &self.spec.health {
            self.health_tracker = Some(HealthTrackerState {
                tracker: crate::core::policy::HealthTracker::new_healthy(health.policy),
            });
            self.health_generation = self.health_generation.wrapping_add(1);
            self.health_in_flight = false;
            self.health_deadline = Some(Instant::now() + health.timing.interval);

            self.readiness_generation = self.readiness_generation.wrapping_add(1);
            let separate_readiness = health.readiness_probe().is_some();
            self.readiness = if separate_readiness {
                HealthStatus::Unknown
            } else {
                HealthStatus::Healthy
            };
            self.readiness_tracker = Some(HealthTrackerState {
                tracker: if separate_readiness {
                    crate::core::policy::HealthTracker::new(health.policy)
                } else {
                    crate::core::policy::HealthTracker::new_healthy(health.policy)
                },
            });
            let _ = self.readiness_tx.send_replace(self.readiness);
        } else {
            self.health_tracker = None;
            self.health_deadline = None;
            self.readiness_tracker = None;
            self.readiness = HealthStatus::Unknown;
            let _ = self.readiness_tx.send_replace(HealthStatus::Unknown);
        }

        if self.lifecycle.restart_attempt() > 0 {
            self.stable_deadline = Some(Instant::now() + self.spec.reset_after);
        }

        self.publish();

        if self.auto_recovery_pending {
            self.auto_recovery_pending = false;
            let _ = self.recovery_tx.send(());
        }

        let snapshot = self.snapshot();
        if let Some(reply) = self.pending_start.take() {
            let _ = reply.send(Ok(CommandResult {
                outcome: StartOutcome::Started,
                snapshot: snapshot.clone(),
            }));
        }
        if let Some(reply) = self.pending_restart.take() {
            let _ = reply.send(Ok(CommandResult {
                outcome: StartOutcome::Started,
                snapshot,
            }));
        }
    }

    async fn on_start_failed(&mut self, reason: RestartReason, error: BackgroundError) {
        self.execution = Execution::Idle;
        #[cfg(feature = "tracing")]
        tracing::warn!(service = %self.id, error = %error, "service start failed");
        self.early_exit = None;

        if self.pending_stop.is_some() {
            self.finish_stop_immediate(ExitReason::Manual);
            return;
        }
        if self.pending_kill.is_some() {
            self.finish_stop_immediate(ExitReason::Killed);
            return;
        }
        if self.pending_restart.is_some() {
            self.lifecycle.start_failed(error.clone());
            self.publish();
            if let Some(reply) = self.pending_restart.take() {
                let _ = reply.send(Err(error));
            }
            return;
        }

        self.lifecycle.start_failed(error.clone());
        self.publish();
        self.handle_failure(reason, error).await;
    }

    async fn on_start_cancelled(&mut self) {
        self.execution = Execution::Idle;
        self.early_exit = None;

        if self.pending_stop.is_some() {
            self.finish_stop_immediate(ExitReason::Manual);
            return;
        }
        if self.pending_kill.is_some() {
            self.finish_stop_immediate(ExitReason::Killed);
            return;
        }
        if self.pending_restart.is_some() {
            self.lifecycle
                .finish_stop(synthetic_exit(ExitReason::Manual));
            if self.lifecycle.begin_start() == StartDecision::Start {
                self.spawn_start();
            }
            self.publish();
            return;
        }

        if self.lifecycle.phase() == ServicePhase::Starting {
            self.lifecycle
                .start_failed(self.error(ErrorCode::StartFailed, "start attempt was cancelled"));
            self.publish();
        }
    }

    async fn on_run_exited(&mut self, exit: ServiceExit) {
        self.execution = Execution::Idle;

        if self.lifecycle.phase() == ServicePhase::Starting {
            self.early_exit = Some(exit);
            return;
        }

        self.early_exit = None;

        if self.lifecycle.phase() == ServicePhase::Stopping {
            if self.pending_restart.is_some() {
                let reply = self.pending_restart.take();
                self.lifecycle.finish_stop(exit.clone());
                self.events.emit(ServiceEvent::Exit {
                    id: self.id.clone(),
                    exit,
                    will_restart: true,
                });
                if self.lifecycle.begin_start() == StartDecision::Start {
                    self.spawn_start();
                }
                self.pending_restart = reply;
                self.publish();
                return;
            }

            if let Some(reason) = self.health_restart_reason.take() {
                let error = self.error(ErrorCode::Internal, "service became unhealthy");
                self.lifecycle.force_stop_failed(error.clone());
                self.publish();
                self.events.emit(ServiceEvent::Exit {
                    id: self.id.clone(),
                    exit,
                    will_restart: true,
                });
                self.handle_failure(reason, error).await;
                return;
            }

            self.lifecycle.finish_stop(exit.clone());
            #[cfg(feature = "tracing")]
            tracing::info!(service = %self.id, "service stopped");
            self.publish();
            self.events.emit(ServiceEvent::Exit {
                id: self.id.clone(),
                exit,
                will_restart: false,
            });
            self.resolve_stop(StopOutcome::Stopped);
            return;
        }

        if self.lifecycle.phase() != ServicePhase::Running {
            return;
        }

        let reason = self.lifecycle.run_exited(exit.clone());
        let next_attempt = self.lifecycle.restart_attempt().saturating_add(1);
        let will_restart =
            self.spec.restart.should_restart(reason) && next_attempt <= self.spec.max_attempts;

        let error = match reason {
            RestartReason::CleanExit => self.error(ErrorCode::Internal, "service exited"),
            _ => self.error(
                ErrorCode::StartFailed,
                format!("service exited unexpectedly ({:?})", exit.reason),
            ),
        };
        if reason != RestartReason::CleanExit {
            self.lifecycle.set_last_error(error.clone());
        }

        self.clear_health_state();
        self.publish();
        self.events.emit(ServiceEvent::Exit {
            id: self.id.clone(),
            exit,
            will_restart,
        });

        if will_restart {
            self.handle_failure(reason, error).await;
        }
    }

    fn on_run_stop_failed(&mut self, error: BackgroundError) {
        self.execution = Execution::Idle;
        self.lifecycle.force_stop_failed(error.clone());
        self.publish();

        if let Some(reply) = self.pending_stop.take() {
            let _ = reply.send(Err(error.clone()));
        }
        if let Some(reply) = self.pending_kill.take() {
            let _ = reply.send(Err(error));
        }
    }

    async fn on_health_result(&mut self, report: HealthReport, generation: u64) {
        if generation != self.health_generation || self.lifecycle.phase() != ServicePhase::Running {
            return;
        }

        self.health_in_flight = false;
        let Some(state) = self.health_tracker.as_mut() else {
            return;
        };

        let previous = state.tracker.status();
        let current = if report.status == HealthStatus::Healthy {
            state.tracker.on_success()
        } else {
            state.tracker.on_failure()
        };

        let changed = previous != current;
        self.lifecycle.health_changed(current);
        if changed {
            self.events.emit(ServiceEvent::Health {
                id: self.id.clone(),
                health: current,
                message: report.message.clone(),
                checked_at: report.checked_at,
            });
            // Status carries a full snapshot. Publish only on a real health
            // transition; a periodic probe that returns the same status must
            // not flood frontend events or the audit buffer.
            self.publish();
        }

        // Without a dedicated readiness probe, readiness follows liveness,
        // preserving the original single-probe behavior.
        if self
            .spec
            .health
            .as_ref()
            .is_some_and(|health| health.readiness_probe().is_none())
            && self.readiness != current
        {
            self.readiness = current;
            let _ = self.readiness_tx.send_replace(current);
            self.events.emit(ServiceEvent::Readiness {
                id: self.id.clone(),
                readiness: current,
                message: report.message.clone(),
                checked_at: report.checked_at,
            });
        }

        if current == HealthStatus::Unhealthy
            && previous != HealthStatus::Unhealthy
            && self.spec.health.is_some()
        {
            let next_attempt = self.lifecycle.restart_attempt().saturating_add(1);
            let should_restart = self
                .spec
                .restart
                .should_restart(RestartReason::HealthFailure)
                && next_attempt <= self.spec.max_attempts;
            if should_restart {
                self.health_restart_reason = Some(RestartReason::HealthFailure);
                self.lifecycle.begin_stop();
                self.health_deadline = None;
                self.health_in_flight = false;
                if let Some(run) = self.execution.run() {
                    run.stop(StopMode::Graceful).await;
                }
                self.publish();
                return;
            }
        }

        if let Some(health) = &self.spec.health {
            self.health_deadline = Some(Instant::now() + health.timing.interval);
        }
    }

    fn on_readiness_result(&mut self, report: HealthReport, generation: u64) {
        if generation != self.readiness_generation
            || self.lifecycle.phase() != ServicePhase::Running
        {
            return;
        }

        let Some(state) = self.readiness_tracker.as_mut() else {
            return;
        };
        let previous = state.tracker.status();
        let current = if report.status == HealthStatus::Healthy {
            state.tracker.on_success()
        } else {
            state.tracker.on_failure()
        };
        if current != previous {
            self.readiness = current;
            let _ = self.readiness_tx.send_replace(current);
            self.events.emit(ServiceEvent::Readiness {
                id: self.id.clone(),
                readiness: current,
                message: report.message.clone(),
                checked_at: report.checked_at,
            });
        }
    }

    async fn handle_failure(&mut self, reason: RestartReason, error: BackgroundError) {
        let next_attempt = self.lifecycle.restart_attempt().saturating_add(1);
        let should_restart =
            self.spec.restart.should_restart(reason) && next_attempt <= self.spec.max_attempts;

        if should_restart {
            let factor = fastrand::f64() * 2.0 - 1.0;
            let delay = self.spec.backoff.jittered_delay(next_attempt, factor);
            let next_restart_at = now_ms() + delay.as_millis() as u64;

            self.lifecycle
                .schedule_restart(next_attempt, next_restart_at, Some(error.clone()));
            #[cfg(feature = "tracing")]
            tracing::warn!(
                service = %self.id,
                attempt = next_attempt,
                delay_ms = delay.as_millis() as u64,
                "service restart scheduled"
            );
            self.restart_deadline = Some(Instant::now() + delay);
            self.auto_recovery_pending = true;
            self.stable_deadline = None;
            self.clear_health_state();
            self.publish();
            self.events.emit(ServiceEvent::Restart {
                id: self.id.clone(),
                attempt: next_attempt,
                delay_ms: delay.as_millis() as u64,
                next_restart_at,
                reason,
            });

            let snapshot = self.snapshot();
            if let Some(reply) = self.pending_start.take() {
                let _ = reply.send(Ok(CommandResult {
                    outcome: StartOutcome::Restarting,
                    snapshot: snapshot.clone(),
                }));
            }
            if let Some(reply) = self.pending_restart.take() {
                let _ = reply.send(Ok(CommandResult {
                    outcome: StartOutcome::Restarting,
                    snapshot,
                }));
            }
        } else {
            self.auto_recovery_pending = false;
            self.publish();
            if let Some(reply) = self.pending_start.take() {
                let _ = reply.send(Err(error.clone()));
            }
            if let Some(reply) = self.pending_restart.take() {
                let _ = reply.send(Err(error));
            }
        }
    }

    async fn on_health_deadline(&mut self) {
        if self.lifecycle.phase() != ServicePhase::Running || self.health_in_flight {
            self.health_deadline = None;
            return;
        }

        let (Some(health), Some(run)) = (&self.spec.health, self.execution.run()) else {
            self.health_deadline = None;
            return;
        };

        self.health_deadline = None;
        self.health_in_flight = true;

        let probe = health.probe.clone();
        let readiness_probe = health.readiness_probe().cloned();
        let check_timeout = health.timing.timeout;
        let generation = self.health_generation;
        let readiness_generation = self.readiness_generation;
        let internal_tx = self.internal_tx.clone();
        let ctx = HealthContext {
            id: self.id.clone(),
            meta: self.spec.service.meta().clone(),
            running: run.info(),
        };

        tokio::spawn(async move {
            let liveness = check_probe(probe, ctx.clone(), check_timeout);
            match readiness_probe {
                Some(readiness_probe) => {
                    let readiness = check_probe(readiness_probe, ctx, check_timeout);
                    let (liveness, readiness) = tokio::join!(liveness, readiness);
                    let _ = internal_tx.send(InternalEvent::HealthResult {
                        report: liveness,
                        generation,
                    });
                    let _ = internal_tx.send(InternalEvent::ReadinessResult {
                        report: readiness,
                        generation: readiness_generation,
                    });
                }
                None => {
                    let report = liveness.await;
                    let _ = internal_tx.send(InternalEvent::HealthResult { report, generation });
                }
            }
        });
    }

    async fn on_restart_deadline(&mut self) {
        if self.lifecycle.phase() != ServicePhase::Restarting {
            self.restart_deadline = None;
            return;
        }

        self.restart_deadline = None;
        self.lifecycle.restart_begun();
        self.spawn_start();
        self.publish();
    }

    fn on_stable_deadline(&mut self) {
        if self.lifecycle.phase() == ServicePhase::Running {
            self.lifecycle.mark_stable();
            self.publish();
        }
        self.stable_deadline = None;
    }

    fn finish_stop_immediate(&mut self, reason: ExitReason) {
        self.early_exit = None;
        let exit = synthetic_exit(reason);
        self.lifecycle.finish_stop(exit.clone());
        self.clear_health_state();
        self.stable_deadline = None;
        self.restart_deadline = None;
        #[cfg(feature = "tracing")]
        tracing::info!(service = %self.id, "service stopped");
        self.publish();
        self.events.emit(ServiceEvent::Exit {
            id: self.id.clone(),
            exit,
            will_restart: false,
        });
        self.resolve_stop(StopOutcome::Stopped);
    }

    fn resolve_stop(&mut self, outcome: StopOutcome) {
        let snapshot = self.snapshot();
        if let Some(reply) = self.pending_stop.take() {
            let _ = reply.send(Ok(CommandResult {
                outcome,
                snapshot: snapshot.clone(),
            }));
        }
        if let Some(reply) = self.pending_kill.take() {
            let _ = reply.send(Ok(CommandResult { outcome, snapshot }));
        }
    }

    fn clear_health_state(&mut self) {
        self.health_tracker = None;
        self.health_generation = self.health_generation.wrapping_add(1);
        self.health_in_flight = false;
        self.health_deadline = None;

        self.readiness_tracker = None;
        self.readiness = HealthStatus::Unknown;
        self.readiness_generation = self.readiness_generation.wrapping_add(1);
        let _ = self.readiness_tx.send_replace(HealthStatus::Unknown);
    }

    fn publish(&self) {
        let snapshot = self.snapshot();
        if snapshot.phase == ServicePhase::Running {
            self.typed_registry.mark_ready(&self.id, true);
        }
        if matches!(
            snapshot.phase,
            ServicePhase::Stopping
                | ServicePhase::Stopped
                | ServicePhase::Failed
                | ServicePhase::Restarting
        ) {
            self.typed_registry.remove_service(&self.id);
        }
        if let (Some(registry), Some(share)) = (&self.shared_registry, &self.spec.share) {
            registry.publish(share, &snapshot);
        }
        let _ = self.snapshot_tx.send_replace(snapshot.clone());
        self.events.emit(ServiceEvent::Status { snapshot });
    }

    fn snapshot(&self) -> ServiceSnapshot {
        self.lifecycle.snapshot(now_ms())
    }

    fn error(&self, code: ErrorCode, message: impl Into<String>) -> BackgroundError {
        BackgroundError::new(code, message).with_service_id(self.id.clone())
    }
}

impl Drop for ServiceActor {
    fn drop(&mut self) {
        if let Some(task) = self.execution.start_task() {
            task.cancel.cancel();
        }
        if let Some(run) = self.execution.run() {
            let _ = run.stop_tx.try_send(StopMode::Force);
        }
    }
}

fn spawn_start_task(
    spec: ServiceSpec,
    ctx: ServiceContext,
    internal_tx: mpsc::UnboundedSender<InternalEvent>,
    cancel: CancellationToken,
    semaphore: Arc<Semaphore>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let _permit = tokio::select! {
            _ = cancel.cancelled() => {
                let _ = internal_tx.send(InternalEvent::StartCancelled);
                return;
            }
            permit = semaphore.acquire_owned() => match permit {
                Ok(permit) => permit,
                Err(_) => {
                    let _ = internal_tx.send(InternalEvent::StartFailed {
                        reason: RestartReason::StartFailed,
                        error: BackgroundError::new(ErrorCode::Internal, "start semaphore closed")
                            .with_service_id(ctx.id.clone()),
                    });
                    return;
                }
            }
        };

        match run_preflight(&spec, &ctx, &cancel).await {
            Ok(()) => {}
            Err(StartCheckError::Cancelled) => {
                let _ = internal_tx.send(InternalEvent::StartCancelled);
                return;
            }
            Err(StartCheckError::Failed(error)) => {
                let _ = internal_tx.send(InternalEvent::StartFailed {
                    reason: RestartReason::PreflightFailed,
                    error,
                });
                return;
            }
        }

        let start = tokio::select! {
            _ = cancel.cancelled() => {
                let _ = internal_tx.send(InternalEvent::StartCancelled);
                return;
            }
            result = timeout(spec.start_timeout, spec.service.start(&ctx)) => result,
        };

        let running = match start {
            Err(_) => {
                let _ = internal_tx.send(InternalEvent::StartFailed {
                    reason: RestartReason::StartFailed,
                    error: BackgroundError::new(ErrorCode::StartTimeout, "start timed out")
                        .with_service_id(ctx.id.clone()),
                });
                return;
            }
            Ok(Err(error)) => {
                let _ = internal_tx.send(InternalEvent::StartFailed {
                    reason: RestartReason::StartFailed,
                    error,
                });
                return;
            }
            Ok(Ok(running)) => running,
        };

        let info = running.info();
        let started_at_ms = now_ms();
        let (startup_exit_tx, mut startup_exit_rx) = watch::channel(None);
        let run = spawn_run_task(running, spec.shutdown, internal_tx.clone(), startup_exit_tx);

        if cancel.is_cancelled() {
            stop_run_and_wait(
                &run,
                StopMode::Graceful,
                &mut startup_exit_rx,
                spec.shutdown,
            )
            .await;
            let _ = internal_tx.send(InternalEvent::StartCancelled);
            return;
        }

        let Some(health) = spec.health.clone() else {
            let _ = internal_tx.send(InternalEvent::StartReady {
                run,
                info,
                started_at_ms,
            });
            return;
        };

        let deadline = Instant::now() + health.timing.startup_timeout;
        let period = health.timing.startup_interval.max(Duration::from_millis(1));
        let mut ticker = interval_at(Instant::now(), period);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    stop_run_and_wait(&run, StopMode::Graceful, &mut startup_exit_rx, spec.shutdown).await;
                    let _ = internal_tx.send(InternalEvent::StartCancelled);
                    return;
                }
                changed = startup_exit_rx.changed() => {
                    let _ = changed;
                    let result = startup_exit_rx.borrow().clone();
                    if let Some(result) = result {
                        let error = match result {
                            Ok(exit) => BackgroundError::new(
                                ErrorCode::StartFailed,
                                "service exited during startup",
                            )
                            .with_service_id(ctx.id.clone())
                            .with_details(serde_json::to_value(exit).unwrap_or_default()),
                            Err(error) => error,
                        };
                        let _ = internal_tx.send(InternalEvent::StartFailed {
                            reason: RestartReason::AbnormalExit,
                            error,
                        });
                        return;
                    }
                }
                _ = sleep_until(deadline) => {
                    stop_run_and_wait(&run, StopMode::Force, &mut startup_exit_rx, spec.shutdown).await;
                    let _ = internal_tx.send(InternalEvent::StartFailed {
                        reason: RestartReason::StartFailed,
                        error: BackgroundError::new(
                            ErrorCode::HealthTimeout,
                            "startup health check timed out",
                        )
                        .with_service_id(ctx.id.clone()),
                    });
                    return;
                }
                _ = ticker.tick() => {
                    let health_ctx = HealthContext {
                        id: ctx.id.clone(),
                        meta: ctx.meta.clone(),
                        running: info.clone(),
                    };
                    let report = match timeout(health.timing.timeout, health.startup_probe().check(&health_ctx)).await {
                        Ok(report) => report,
                        Err(_) => HealthReport::unhealthy("startup health probe timed out", now_ms()),
                    };
                    if report.status == HealthStatus::Healthy {
                        let _ = internal_tx.send(InternalEvent::StartReady {
                            run,
                            info,
                            started_at_ms,
                        });
                        return;
                    }
                }
            }
        }
    })
}

enum StartCheckError {
    Cancelled,
    Failed(BackgroundError),
}

async fn run_preflight(
    spec: &ServiceSpec,
    ctx: &ServiceContext,
    cancel: &CancellationToken,
) -> Result<(), StartCheckError> {
    let total = async {
        for check in &spec.preflight {
            let result = tokio::select! {
                _ = cancel.cancelled() => return Err(StartCheckError::Cancelled),
                result = timeout(spec.preflight_check_timeout, check.check(ctx)) => result,
            };

            match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => return Err(StartCheckError::Failed(error)),
                Err(_) => {
                    return Err(StartCheckError::Failed(
                        BackgroundError::new(
                            ErrorCode::PrecheckFailed,
                            format!("preflight check '{}' timed out", check.name()),
                        )
                        .with_service_id(ctx.id.clone()),
                    ));
                }
            }
        }
        Ok(())
    };

    tokio::select! {
        _ = cancel.cancelled() => Err(StartCheckError::Cancelled),
        result = timeout(spec.preflight_timeout, total) => match result {
            Ok(result) => result,
            Err(_) => Err(StartCheckError::Failed(
                BackgroundError::new(ErrorCode::PrecheckFailed, "preflight timed out")
                    .with_service_id(ctx.id.clone()),
            )),
        },
    }
}

fn spawn_run_task(
    mut running: Box<dyn RunningService>,
    shutdown: ShutdownPolicy,
    internal_tx: mpsc::UnboundedSender<InternalEvent>,
    startup_exit_tx: watch::Sender<Option<Result<ServiceExit, BackgroundError>>>,
) -> RunTask {
    let info = Arc::new(Mutex::new(running.info()));
    let metrics = running.metrics_handle();
    let task_info = info.clone();
    let (stop_tx, mut stop_rx) = mpsc::channel(4);

    let join = tokio::spawn(async move {
        let mut wait = Box::pin(running.wait());

        tokio::select! {
            mode = stop_rx.recv() => {
                let Some(mode) = mode else { return; };
                drop(wait);

                let reason = match mode {
                    StopMode::Graceful => ExitReason::Manual,
                    StopMode::Force => ExitReason::Killed,
                };
                let result = stop_running(&mut running, mode, shutdown).await;
                task_info.lock().unwrap().alive = false;

                match result {
                    Ok(()) => {
                        let exit = ServiceExit {
                            code: None,
                            signal: None,
                            reason,
                            at: now_ms(),
                        };
                        let _ = startup_exit_tx.send(Some(Ok(exit.clone())));
                        let _ = internal_tx.send(InternalEvent::RunExited { exit });
                    }
                    Err(error) => {
                        let _ = startup_exit_tx.send(Some(Err(error.clone())));
                        let _ = internal_tx.send(InternalEvent::RunStopFailed { error });
                    }
                }
            }
            exit = &mut wait => {
                task_info.lock().unwrap().alive = false;
                let _ = startup_exit_tx.send(Some(Ok(exit.clone())));
                let _ = internal_tx.send(InternalEvent::RunExited { exit });
            }
        }
    });

    RunTask {
        stop_tx,
        info,
        metrics,
        _join: join,
    }
}

async fn stop_running(
    running: &mut Box<dyn RunningService>,
    mode: StopMode,
    shutdown: ShutdownPolicy,
) -> Result<(), BackgroundError> {
    match mode {
        StopMode::Graceful => {
            match timeout(shutdown.graceful_timeout, running.stop(StopMode::Graceful)).await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(_)) | Err(_) => force_stop(running, shutdown).await,
            }
        }
        StopMode::Force => force_stop(running, shutdown).await,
    }
}

async fn force_stop(
    running: &mut Box<dyn RunningService>,
    shutdown: ShutdownPolicy,
) -> Result<(), BackgroundError> {
    match timeout(shutdown.force_timeout, running.stop(StopMode::Force)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(BackgroundError::new(
            ErrorCode::StopFailed,
            error.to_string(),
        )),
        Err(_) => Err(BackgroundError::new(
            ErrorCode::StopTimeout,
            "force stop timed out",
        )),
    }
}

async fn stop_run_and_wait(
    run: &RunTask,
    mode: StopMode,
    exit_rx: &mut watch::Receiver<Option<Result<ServiceExit, BackgroundError>>>,
    shutdown: ShutdownPolicy,
) {
    run.stop(mode).await;
    let total = shutdown.graceful_timeout + shutdown.force_timeout + Duration::from_millis(100);
    let _ = timeout(total, async {
        loop {
            if exit_rx.borrow().is_some() {
                break;
            }
            if exit_rx.changed().await.is_err() {
                break;
            }
        }
    })
    .await;
}

async fn check_probe(
    probe: Arc<dyn HealthProbe>,
    ctx: HealthContext,
    check_timeout: Duration,
) -> HealthReport {
    match timeout(check_timeout, probe.check(&ctx)).await {
        Ok(report) => report,
        Err(_) => HealthReport::unhealthy("health probe timed out", now_ms()),
    }
}

async fn sleep_until_opt(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => sleep_until(deadline).await,
        None => std::future::pending::<()>().await,
    }
}

fn synthetic_exit(reason: ExitReason) -> ServiceExit {
    ServiceExit {
        code: None,
        signal: None,
        reason,
        at: now_ms(),
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
