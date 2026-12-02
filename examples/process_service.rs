use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tauri_plugin_background::{
    EventSink, ManagerConfig, ProcessGraceful, ProcessServiceBuilder, ServiceEvent, ServiceManager,
    ServiceMeta, ShutdownPolicy,
};

struct PrintSink;

impl EventSink for PrintSink {
    fn emit(&self, event: ServiceEvent) {
        match event {
            ServiceEvent::Log {
                id, stream, line, ..
            } => {
                println!("[{id}] {stream:?}: {line}");
            }
            ServiceEvent::Status { snapshot } => {
                println!(
                    "[{}] {:?} health={:?}",
                    snapshot.meta.id, snapshot.phase, snapshot.health
                );
            }
            _ => {}
        }
    }
}

fn meta() -> ServiceMeta {
    ServiceMeta {
        id: "ticker".into(),
        name: "Ticker process".into(),
        kind: "process".into(),
        description: Some("Runs this same example binary in --child mode".into()),
        tags: vec!["example".into()],
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn run_child() -> ! {
    println!("child process started: {}", std::process::id());
    loop {
        std::thread::sleep(Duration::from_secs(1));
        println!("child tick at {}", now_ms());
    }
}

fn main() {
    if std::env::args().any(|argument| argument == "--child") {
        run_child();
    }

    let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
    runtime.block_on(async {
        let manager = ServiceManager::new(Arc::new(PrintSink), ManagerConfig::default());
        let program = std::env::current_exe().expect("current exe");

        let mut spec = ProcessServiceBuilder::new(meta(), program)
            .arg("--child")
            .capture_logs(true)
            .kill_tree(true)
            // The child ignores stdin; force kill after a short grace period.
            .graceful(ProcessGraceful::None)
            .build();
        spec.shutdown = ShutdownPolicy {
            graceful_timeout: Duration::from_millis(100),
            force_timeout: Duration::from_secs(1),
        };

        manager
            .register(spec)
            .await
            .expect("register process service");
        let started = manager.start("ticker").await.expect("start");
        println!("started: {:?}", started.snapshot.phase);

        tokio::time::sleep(Duration::from_secs(2)).await;

        let stopped = manager.stop("ticker").await.expect("stop");
        println!(
            "stopped: {:?} exit={:?}",
            stopped.snapshot.phase,
            stopped.snapshot.exit.as_ref().map(|exit| exit.reason)
        );

        manager.shutdown().await;
    });
}
