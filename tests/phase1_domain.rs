use std::time::Duration;

use tauri_plugin_background::{
    BackgroundError, BackoffPolicy, ErrorCode, ExitReason, HealthPolicy, HealthStatus,
    HealthTracker, RestartPolicy, RestartReason, ServiceExit, ServiceId, ServiceMeta, ServicePhase,
    ServiceSnapshot, ShutdownPolicy, StartOutcome, StopOutcome,
};

#[test]
fn service_id_is_transparent_and_displayable() {
    let id = ServiceId::new("ml-engine");

    assert_eq!(id.as_str(), "ml-engine");
    assert_eq!(id.to_string(), "ml-engine");
    assert_eq!(serde_json::to_string(&id).unwrap(), "\"ml-engine\"");

    let decoded: ServiceId = serde_json::from_str("\"ml-engine\"").unwrap();
    assert_eq!(decoded, id);
}

#[test]
fn service_meta_serializes_in_camel_case_shape() {
    let meta = ServiceMeta {
        id: ServiceId::new("ml"),
        name: "ML Engine".into(),
        kind: "process".into(),
        description: Some("Local inference".into()),
        tags: vec!["ai".into(), "local".into()],
    };

    let json = serde_json::to_value(&meta).unwrap();
    assert_eq!(json["id"], "ml");
    assert_eq!(json["name"], "ML Engine");
    assert_eq!(json["kind"], "process");
    assert_eq!(json["description"], "Local inference");
    assert_eq!(json["tags"][0], "ai");
    assert_eq!(json["tags"][1], "local");
}

#[test]
fn background_error_serializes_code_and_skips_empty_fields() {
    let err = BackgroundError::new(ErrorCode::NotFound, "Service not found")
        .with_service_id(ServiceId::new("ml"));

    let json = serde_json::to_value(&err).unwrap();
    assert_eq!(json["code"], "NOT_FOUND");
    assert_eq!(json["message"], "Service not found");
    assert_eq!(json["serviceId"], "ml");
    assert!(json.get("details").is_none());

    let bare = BackgroundError::new(ErrorCode::Internal, "boom");
    let json = serde_json::to_value(&bare).unwrap();
    assert_eq!(json["code"], "INTERNAL");
    assert!(json.get("serviceId").is_none());
    assert!(json.get("details").is_none());
}

#[test]
fn phases_and_health_serialize_lowercase() {
    assert_eq!(
        serde_json::to_string(&ServicePhase::Restarting).unwrap(),
        "\"restarting\""
    );
    assert_eq!(
        serde_json::to_string(&ServicePhase::Failed).unwrap(),
        "\"failed\""
    );
    assert_eq!(
        serde_json::to_string(&HealthStatus::Unhealthy).unwrap(),
        "\"unhealthy\""
    );
}

#[test]
fn snapshot_flattens_meta_and_uses_camel_case() {
    let snapshot = ServiceSnapshot {
        meta: ServiceMeta {
            id: ServiceId::new("ml"),
            name: "ML Engine".into(),
            kind: "process".into(),
            description: None,
            tags: vec![],
        },
        phase: ServicePhase::Restarting,
        health: HealthStatus::Unhealthy,
        auto_start: true,
        pid: Some(1234),
        started_at: Some(1_700_000_000_000),
        uptime_ms: Some(42),
        last_error: Some(BackgroundError::new(ErrorCode::StartFailed, "nope")),
        restart_attempt: 2,
        next_restart_at: Some(1_700_000_030_000),
        exit: Some(ServiceExit {
            code: Some(1),
            signal: None,
            reason: ExitReason::Failed,
            at: 1_700_000_000_000,
        }),
        metrics: Some(serde_json::json!({ "port": 9527 })),
    };

    let json = serde_json::to_value(&snapshot).unwrap();
    assert_eq!(json["id"], "ml");
    assert_eq!(json["phase"], "restarting");
    assert_eq!(json["health"], "unhealthy");
    assert_eq!(json["autoStart"], true);
    assert_eq!(json["pid"], 1234);
    assert_eq!(json["startedAt"], 1_700_000_000_000u64);
    assert_eq!(json["uptimeMs"], 42);
    assert_eq!(json["lastError"]["code"], "START_FAILED");
    assert_eq!(json["restartAttempt"], 2);
    assert_eq!(json["nextRestartAt"], 1_700_000_030_000u64);
    assert_eq!(json["exit"]["reason"], "failed");
    assert_eq!(json["metrics"]["port"], 9527);
}

#[test]
fn outcomes_serialize_in_camel_case() {
    assert_eq!(
        serde_json::to_string(&StartOutcome::AlreadyRunning).unwrap(),
        "\"alreadyRunning\""
    );
    assert_eq!(
        serde_json::to_string(&StartOutcome::Restarting).unwrap(),
        "\"restarting\""
    );
    assert_eq!(
        serde_json::to_string(&StopOutcome::AlreadyStopped).unwrap(),
        "\"alreadyStopped\""
    );
}

#[test]
fn backoff_is_exponential_and_capped() {
    let policy = BackoffPolicy {
        initial: Duration::from_millis(500),
        multiplier: 2.0,
        max: Duration::from_secs(30),
        jitter: 0.2,
    };

    assert_eq!(policy.delay_for_attempt(0), Duration::from_millis(500));
    assert_eq!(policy.delay_for_attempt(1), Duration::from_millis(500));
    assert_eq!(policy.delay_for_attempt(2), Duration::from_millis(1_000));
    assert_eq!(policy.delay_for_attempt(3), Duration::from_millis(2_000));
    assert_eq!(policy.delay_for_attempt(4), Duration::from_millis(4_000));
    assert_eq!(policy.delay_for_attempt(20), Duration::from_secs(30));
}

#[test]
fn backoff_applies_bounded_jitter() {
    let policy = BackoffPolicy {
        initial: Duration::from_millis(500),
        multiplier: 2.0,
        max: Duration::from_secs(30),
        jitter: 0.2,
    };

    assert_eq!(policy.jittered_delay(2, 0.0).as_millis(), 1_000);
    assert_eq!(policy.jittered_delay(2, 1.0).as_millis(), 1_200);
    assert_eq!(policy.jittered_delay(2, -1.0).as_millis(), 800);
    // Factor outside [-1, 1] is clamped.
    assert_eq!(policy.jittered_delay(2, 5.0).as_millis(), 1_200);
    assert_eq!(policy.jittered_delay(2, -5.0).as_millis(), 800);
}

#[test]
fn health_tracker_requires_failure_threshold() {
    let mut tracker = HealthTracker::new(HealthPolicy {
        failure_threshold: 3,
        success_threshold: 1,
    });

    assert_eq!(tracker.status(), HealthStatus::Unknown);
    assert_eq!(tracker.on_success(), HealthStatus::Healthy);
    assert_eq!(tracker.on_failure(), HealthStatus::Healthy);
    assert_eq!(tracker.on_failure(), HealthStatus::Healthy);
    assert_eq!(tracker.on_failure(), HealthStatus::Unhealthy);
    assert_eq!(tracker.on_failure(), HealthStatus::Unhealthy);
    assert_eq!(tracker.on_success(), HealthStatus::Healthy);
}

#[test]
fn health_tracker_requires_success_threshold_to_recover() {
    let mut tracker = HealthTracker::new(HealthPolicy {
        failure_threshold: 2,
        success_threshold: 2,
    });

    assert_eq!(tracker.on_failure(), HealthStatus::Unknown);
    assert_eq!(tracker.on_failure(), HealthStatus::Unhealthy);
    assert_eq!(tracker.on_success(), HealthStatus::Unhealthy);
    assert_eq!(tracker.on_success(), HealthStatus::Healthy);
    assert_eq!(tracker.on_failure(), HealthStatus::Healthy);
    assert_eq!(tracker.on_failure(), HealthStatus::Unhealthy);
}

#[test]
fn restart_policy_decides_by_reason() {
    let cases = [
        (RestartReason::StartFailed, false),
        (RestartReason::AbnormalExit, false),
        (RestartReason::CleanExit, false),
        (RestartReason::HealthFailure, false),
        (RestartReason::PreflightFailed, false),
        (RestartReason::ManualStop, false),
        (RestartReason::Killed, false),
    ];
    for (reason, expected) in cases {
        assert_eq!(
            RestartPolicy::Never.should_restart(reason),
            expected,
            "Never/{reason:?}"
        );
    }

    let on_failure = [
        (RestartReason::StartFailed, true),
        (RestartReason::AbnormalExit, true),
        (RestartReason::CleanExit, false),
        (RestartReason::HealthFailure, false),
        (RestartReason::PreflightFailed, false),
        (RestartReason::ManualStop, false),
        (RestartReason::Killed, false),
    ];
    for (reason, expected) in on_failure {
        assert_eq!(
            RestartPolicy::OnFailure.should_restart(reason),
            expected,
            "OnFailure/{reason:?}"
        );
    }

    let always = [
        (RestartReason::StartFailed, true),
        (RestartReason::AbnormalExit, true),
        (RestartReason::CleanExit, true),
        (RestartReason::HealthFailure, true),
        (RestartReason::PreflightFailed, false),
        (RestartReason::ManualStop, false),
        (RestartReason::Killed, false),
    ];
    for (reason, expected) in always {
        assert_eq!(
            RestartPolicy::Always.should_restart(reason),
            expected,
            "Always/{reason:?}"
        );
    }

    let on_unhealthy = [
        (RestartReason::StartFailed, false),
        (RestartReason::AbnormalExit, false),
        (RestartReason::CleanExit, false),
        (RestartReason::HealthFailure, true),
        (RestartReason::PreflightFailed, false),
        (RestartReason::ManualStop, false),
        (RestartReason::Killed, false),
    ];
    for (reason, expected) in on_unhealthy {
        assert_eq!(
            RestartPolicy::OnUnhealthy.should_restart(reason),
            expected,
            "OnUnhealthy/{reason:?}"
        );
    }
}

#[test]
fn restart_policy_serializes_in_camel_case() {
    assert_eq!(
        serde_json::to_string(&RestartPolicy::OnFailure).unwrap(),
        "\"onFailure\""
    );
    assert_eq!(
        serde_json::to_string(&RestartPolicy::OnUnhealthy).unwrap(),
        "\"onUnhealthy\""
    );
    assert_eq!(
        serde_json::to_string(&RestartPolicy::Always).unwrap(),
        "\"always\""
    );
    assert_eq!(
        serde_json::to_string(&RestartPolicy::Never).unwrap(),
        "\"never\""
    );
}

#[test]
fn shutdown_policy_has_expected_defaults() {
    let policy = ShutdownPolicy::default();
    assert_eq!(policy.graceful_timeout, Duration::from_secs(5));
    assert_eq!(policy.force_timeout, Duration::from_secs(2));
}
