use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tauri_plugin_background::{LogBuffer, LogStream, ServiceId, ServiceLog};

fn temp_dir() -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "tauri-plugin-background-log-names-{}-{nonce}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn log(id: &str, line: &str, timestamp: u64) -> ServiceLog {
    ServiceLog {
        id: ServiceId::new(id),
        stream: LogStream::Stdout,
        line: line.into(),
        timestamp,
    }
}

fn log_files(dir: &Path) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    entries
        .filter_map(|entry| {
            let path = entry.ok()?.path();
            if path.extension().and_then(|extension| extension.to_str()) != Some("log") {
                return None;
            }
            path.file_name()
                .and_then(|name| name.to_str())
                .map(str::to_owned)
        })
        .collect()
}

#[test]
fn colliding_service_ids_write_separate_log_files() {
    let dir = temp_dir();
    let buffer = LogBuffer::with_file_options(100, &dir, 0).unwrap();
    buffer.record(log("a/b", "from-a", 1));
    buffer.record(log("a_b", "from-b", 2));

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let mut names = log_files(&dir);
        if names.len() >= 2 {
            names.sort();
            assert!(
                names.iter().any(|name| name == "a_b.log"),
                "safe id should keep its name: {names:?}"
            );
            assert!(
                names.iter().any(|name| name.starts_with("a_b-")),
                "unsafe id should get a hash suffix: {names:?}"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "expected two distinct log files, got {names:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    drop(buffer);
    let _ = std::fs::remove_dir_all(dir);
}
