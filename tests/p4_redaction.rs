use tauri_plugin_background::{BackgroundConfig, LogRedactionConfig, Redactor};

#[test]
fn redactor_hides_common_secret_assignments() {
    let redactor = Redactor::default();
    let line = "connect password=hunter2 token=abc123 user=alice";
    let redacted = redactor.redact(line);
    assert!(!redacted.contains("hunter2"));
    assert!(!redacted.contains("abc123"));
    assert!(redacted.contains("password=[REDACTED]"));
    assert!(redacted.contains("token=[REDACTED]"));
    assert!(redacted.contains("user=alice"));
}

#[test]
fn redactor_hides_bearer_tokens_and_json_values() {
    let redactor = Redactor::default();
    let header = redactor.redact("Authorization: Bearer super.secret.token");
    assert!(!header.contains("super.secret.token"));
    assert!(header.contains("Authorization: Bearer [REDACTED]"));

    let json = redactor.redact(r#"{"password":"hunter2","user":"alice"}"#);
    assert!(!json.contains("hunter2"));
    assert!(json.contains(r#""password":"[REDACTED]""#));
    assert!(json.contains(r#""user":"alice""#));
}

#[test]
fn redactor_replaces_configured_literal_secrets() {
    let redactor = Redactor::new(true, vec!["custom-secret-value".into()]);
    let redacted = redactor.redact("payload=custom-secret-value done");
    assert!(!redacted.contains("custom-secret-value"));
    assert!(redacted.contains("[REDACTED]"));
}

#[test]
fn redaction_can_be_disabled() {
    let redactor = Redactor::new(false, Vec::new());
    assert_eq!(redactor.redact("token=abc"), "token=abc");
}

#[test]
fn config_parses_redaction_settings() {
    let config: BackgroundConfig = serde_json::from_value(serde_json::json!({
        "logRedaction": {
            "enabled": false,
            "patterns": ["my-secret"]
        }
    }))
    .unwrap();
    let redaction = config.log_redaction.unwrap();
    assert_eq!(redaction.enabled, Some(false));
    assert_eq!(redaction.patterns, vec!["my-secret"]);
    assert!(!redaction.is_enabled());

    let default = LogRedactionConfig::default();
    assert!(default.is_enabled());
}
