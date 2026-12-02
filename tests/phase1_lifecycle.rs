use tauri_plugin_background::{
    BackgroundError, ErrorCode, ExitReason, HealthStatus, KillDecision, LifecycleState,
    RestartReason, ServiceExit, ServiceId, ServiceMeta, ServicePhase, StartDecision, StopDecision,
};

fn meta() -> ServiceMeta {
    ServiceMeta {
        id: ServiceId::new("svc"),
        name: "Service".into(),
        kind: "test".into(),
        description: None,
        tags: vec![],
    }
}

fn exit(code: Option<i32>, reason: ExitReason) -> ServiceExit {
    ServiceExit {
        code,
        signal: None,
        reason,
        at: 2_000,
    }
}

fn start_running(state: &mut LifecycleState) {
    assert_eq!(state.begin_start(), StartDecision::Start);
    state.launch_succeeded(Some(42), 1_000);
    state.startup_healthy();
}

#[test]
fn start_decision_matrix() {
    let mut state = LifecycleState::new(meta(), false);
    assert_eq!(state.phase(), ServicePhase::Stopped);

    assert_eq!(state.begin_start(), StartDecision::Start);
    assert_eq!(state.phase(), ServicePhase::Starting);
    assert_eq!(state.begin_start(), StartDecision::AlreadyStarting);

    state.launch_succeeded(Some(42), 1_000);
    state.startup_healthy();
    assert_eq!(state.phase(), ServicePhase::Running);
    assert_eq!(state.health(), HealthStatus::Healthy);
    assert_eq!(state.begin_start(), StartDecision::AlreadyRunning);

    state.begin_stop();
    assert_eq!(state.phase(), ServicePhase::Stopping);
    assert_eq!(state.begin_start(), StartDecision::Busy);

    let mut state = LifecycleState::new(meta(), false);
    state.schedule_restart(2, 5_000, None);
    assert_eq!(state.phase(), ServicePhase::Restarting);
    assert_eq!(state.begin_start(), StartDecision::Start);
    assert_eq!(state.phase(), ServicePhase::Starting);
    assert_eq!(state.next_restart_at(), None);
    assert_eq!(state.restart_attempt(), 0);

    let mut state = LifecycleState::new(meta(), false);
    state.begin_start();
    state.start_failed(BackgroundError::new(ErrorCode::StartFailed, "boom"));
    assert_eq!(state.phase(), ServicePhase::Failed);
    assert_eq!(state.begin_start(), StartDecision::Start);
    assert_eq!(state.phase(), ServicePhase::Starting);
    assert_eq!(state.last_error(), None);
}

#[test]
fn stop_decision_matrix() {
    let mut state = LifecycleState::new(meta(), false);
    assert_eq!(state.begin_stop(), StopDecision::AlreadyStopped);

    state.begin_start();
    assert_eq!(state.begin_stop(), StopDecision::Stop);
    assert_eq!(state.phase(), ServicePhase::Stopping);
    assert_eq!(state.begin_stop(), StopDecision::AlreadyStopping);

    state.finish_stop(exit(Some(0), ExitReason::Manual));
    assert_eq!(state.phase(), ServicePhase::Stopped);
    assert_eq!(state.begin_stop(), StopDecision::AlreadyStopped);

    let mut state = LifecycleState::new(meta(), false);
    state.schedule_restart(1, 5_000, None);
    assert_eq!(state.begin_stop(), StopDecision::Stop);
    assert_eq!(state.phase(), ServicePhase::Stopping);
    assert_eq!(state.next_restart_at(), None);

    let mut state = LifecycleState::new(meta(), false);
    state.begin_start();
    state.start_failed(BackgroundError::new(ErrorCode::StartFailed, "boom"));
    assert_eq!(state.phase(), ServicePhase::Failed);
    assert_eq!(state.begin_stop(), StopDecision::AlreadyStopped);
}

#[test]
fn clean_exit_from_running_stops_the_service() {
    let mut state = LifecycleState::new(meta(), false);
    start_running(&mut state);

    let reason = state.run_exited(exit(Some(0), ExitReason::Exited));
    assert_eq!(reason, RestartReason::CleanExit);
    assert_eq!(state.phase(), ServicePhase::Stopped);
    assert_eq!(state.health(), HealthStatus::Unknown);
    assert_eq!(state.exit().and_then(|exit| exit.code), Some(0));
    assert_eq!(state.pid(), None);
    assert_eq!(state.started_at(), None);
}

#[test]
fn abnormal_exit_from_running_fails_the_service() {
    let mut state = LifecycleState::new(meta(), false);
    start_running(&mut state);

    let reason = state.run_exited(exit(Some(1), ExitReason::Exited));
    assert_eq!(reason, RestartReason::AbnormalExit);
    assert_eq!(state.phase(), ServicePhase::Failed);
    assert_eq!(state.health(), HealthStatus::Unknown);
    assert_eq!(state.exit().and_then(|exit| exit.code), Some(1));

    let mut state = LifecycleState::new(meta(), false);
    start_running(&mut state);
    let reason = state.run_exited(exit(None, ExitReason::Failed));
    assert_eq!(reason, RestartReason::AbnormalExit);
    assert_eq!(state.phase(), ServicePhase::Failed);
}

#[test]
fn exit_before_ready_is_abnormal_even_with_code_zero() {
    let mut state = LifecycleState::new(meta(), false);
    assert_eq!(state.begin_start(), StartDecision::Start);
    state.launch_succeeded(Some(1), 1_000);

    let reason = state.run_exited(exit(Some(0), ExitReason::Exited));
    assert_eq!(reason, RestartReason::AbnormalExit);
    assert_eq!(state.phase(), ServicePhase::Failed);
}

#[test]
fn restart_scheduling_and_beginning_preserve_attempt() {
    let mut state = LifecycleState::new(meta(), false);
    state.schedule_restart(
        1,
        5_000,
        Some(BackgroundError::new(ErrorCode::StartFailed, "boom")),
    );

    assert_eq!(state.phase(), ServicePhase::Restarting);
    assert_eq!(state.restart_attempt(), 1);
    assert_eq!(state.next_restart_at(), Some(5_000));
    assert_eq!(state.health(), HealthStatus::Unknown);
    assert_eq!(
        state.last_error().map(|error| error.code),
        Some(ErrorCode::StartFailed)
    );

    state.restart_begun();
    assert_eq!(state.phase(), ServicePhase::Starting);
    assert_eq!(state.next_restart_at(), None);
    assert_eq!(state.restart_attempt(), 1);
}

#[test]
fn manual_stop_cancels_restart_and_resets_attempts() {
    let mut state = LifecycleState::new(meta(), false);
    state.schedule_restart(3, 5_000, None);
    assert_eq!(state.begin_stop(), StopDecision::Stop);

    state.finish_stop(exit(Some(0), ExitReason::Manual));
    assert_eq!(state.phase(), ServicePhase::Stopped);
    assert_eq!(state.restart_attempt(), 0);
    assert_eq!(state.next_restart_at(), None);
}

#[test]
fn health_changes_only_apply_while_running() {
    let mut state = LifecycleState::new(meta(), false);
    assert!(!state.health_changed(HealthStatus::Healthy));
    assert_eq!(state.health(), HealthStatus::Unknown);

    state.begin_start();
    assert!(!state.health_changed(HealthStatus::Healthy));
    assert_eq!(state.health(), HealthStatus::Unknown);

    state.startup_healthy();
    assert_eq!(state.health(), HealthStatus::Healthy);
    assert!(state.health_changed(HealthStatus::Unhealthy));
    assert_eq!(state.health(), HealthStatus::Unhealthy);

    state.begin_stop();
    assert!(!state.health_changed(HealthStatus::Healthy));
    assert_eq!(state.health(), HealthStatus::Unhealthy);
}

#[test]
fn snapshot_computes_uptime_from_launch_time() {
    let mut state = LifecycleState::new(meta(), true);
    start_running(&mut state);

    let snapshot = state.snapshot(2_500);
    assert_eq!(snapshot.meta.id.as_str(), "svc");
    assert_eq!(snapshot.phase, ServicePhase::Running);
    assert_eq!(snapshot.health, HealthStatus::Healthy);
    assert!(snapshot.auto_start);
    assert_eq!(snapshot.pid, Some(42));
    assert_eq!(snapshot.started_at, Some(1_000));
    assert_eq!(snapshot.uptime_ms, Some(1_500));
    assert_eq!(snapshot.restart_attempt, 0);
    assert_eq!(snapshot.next_restart_at, None);
    assert_eq!(snapshot.exit, None);
}

#[test]
fn kill_decision_matrix() {
    let mut state = LifecycleState::new(meta(), false);
    assert_eq!(state.begin_kill(), KillDecision::AlreadyStopped);

    state.begin_start();
    assert_eq!(state.begin_kill(), KillDecision::Kill);
    assert_eq!(state.phase(), ServicePhase::Stopping);
    assert_eq!(state.begin_kill(), KillDecision::Kill);

    state.finish_stop(exit(None, ExitReason::Killed));
    assert_eq!(state.phase(), ServicePhase::Stopped);
    assert_eq!(state.begin_kill(), KillDecision::AlreadyStopped);
}

#[test]
fn startup_failure_clears_run_fields() {
    let mut state = LifecycleState::new(meta(), false);
    assert_eq!(state.begin_start(), StartDecision::Start);
    state.launch_succeeded(Some(1), 1_000);
    state.startup_failed(BackgroundError::new(ErrorCode::HealthTimeout, "not ready"));

    assert_eq!(state.phase(), ServicePhase::Failed);
    assert_eq!(state.health(), HealthStatus::Unknown);
    assert_eq!(state.pid(), None);
    assert_eq!(state.started_at(), None);
    assert_eq!(
        state.last_error().map(|error| error.code),
        Some(ErrorCode::HealthTimeout)
    );
}

#[test]
fn stable_run_resets_restart_attempt() {
    let mut state = LifecycleState::new(meta(), false);
    state.schedule_restart(3, 5_000, None);
    state.restart_begun();
    state.launch_succeeded(Some(1), 1_000);
    state.startup_healthy();
    state.mark_stable();

    assert_eq!(state.phase(), ServicePhase::Running);
    assert_eq!(state.restart_attempt(), 0);
    assert_eq!(state.next_restart_at(), None);
}
