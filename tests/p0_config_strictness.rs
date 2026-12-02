use tauri_plugin_background::{BackgroundConfig, ErrorCode};

#[test]
fn background_config_rejects_unknown_top_level_fields() {
    let error = serde_json::from_value::<BackgroundConfig>(serde_json::json!({
        "logRedactionn": { "enabled": false }
    }))
    .expect_err("a misspelled config key must not be ignored");
    assert!(
        error.to_string().contains("unknown field"),
        "unexpected error: {error}"
    );
}

#[test]
fn log_batch_settings_parse_and_validate() {
    let config: BackgroundConfig = serde_json::from_value(serde_json::json!({
        "logBatchMs": 50,
        "logBatchMax": 10
    }))
    .unwrap();
    assert_eq!(config.log_batch_ms, 50);
    assert_eq!(config.log_batch_max, 10);
    config.validate().unwrap();

    let invalid: BackgroundConfig =
        serde_json::from_value(serde_json::json!({ "logBatchMax": 0 })).unwrap();
    assert_eq!(
        invalid.validate().unwrap_err().code,
        ErrorCode::InvalidConfig
    );
}

#[test]
fn log_redaction_rejects_unknown_fields() {
    let error = serde_json::from_value::<BackgroundConfig>(serde_json::json!({
        "logRedaction": { "enable": false }
    }))
    .expect_err("a misspelled redaction key must not silently keep the default");
    assert!(
        error.to_string().contains("unknown field"),
        "unexpected error: {error}"
    );
}
