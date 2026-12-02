use std::path::PathBuf;

fn bindings_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("guest-js/src/bindings")
}

#[test]
fn generated_bindings_use_json_numbers_instead_of_bigint() {
    for entry in std::fs::read_dir(bindings_dir()).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().and_then(|value| value.to_str()) != Some("ts") {
            continue;
        }
        let content = std::fs::read_to_string(&path).unwrap();
        assert!(
            !content.contains("bigint"),
            "{} still contains bigint; u64 wire values must be JSON numbers",
            path.display()
        );
    }
}

#[test]
fn health_probe_config_uses_camel_case_fields() {
    let content = std::fs::read_to_string(bindings_dir().join("HealthProbeConfig.ts")).unwrap();
    assert!(content.contains("expectedStatus"), "{content}");
    assert!(content.contains("timeoutMs"), "{content}");
    assert!(!content.contains("expected_status"), "{content}");
    assert!(!content.contains("timeout_ms"), "{content}");
}

#[test]
fn npm_package_manifest_ships_the_runtime_artifacts() {
    let manifest: serde_json::Value =
        serde_json::from_str(include_str!("../package.json")).unwrap();
    let files = manifest["files"].as_array().unwrap();
    let files: Vec<&str> = files.iter().filter_map(|value| value.as_str()).collect();
    for expected in [
        "dist-js",
        "README.md",
        "README.zh-CN.md",
        "LICENSE-MIT",
        "LICENSE-APACHE",
    ] {
        assert!(files.contains(&expected), "missing package file {expected}");
    }
    assert_eq!(manifest["types"], "./dist-js/index.d.ts");
    assert_eq!(manifest["module"], "./dist-js/index.js");
    assert_eq!(manifest["main"], "./dist-js/index.cjs");
}

#[test]
fn crate_metadata_points_documentation_at_docs_rs() {
    let manifest = include_str!("../Cargo.toml");
    assert!(manifest.contains("documentation = \"https://docs.rs/tauri-plugin-background\""));
}
