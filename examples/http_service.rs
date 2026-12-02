use std::sync::Arc;
use std::time::Duration;

use axum::{Router, routing::get};
use tauri_plugin_background::{
    EventSink, HttpServiceBuilder, ManagerConfig, ServiceEvent, ServiceManager, ServiceMeta,
};

struct PrintSink;

impl EventSink for PrintSink {
    fn emit(&self, event: ServiceEvent) {
        if let ServiceEvent::Log { id, line, .. } = event {
            println!("[{id}] {line}");
        }
    }
}

fn meta() -> ServiceMeta {
    ServiceMeta {
        id: "http-demo".into(),
        name: "HTTP demo".into(),
        kind: "http".into(),
        description: Some("In-process axum server".into()),
        tags: vec!["example".into()],
    }
}

#[tokio::main]
async fn main() {
    let manager = ServiceManager::new(Arc::new(PrintSink), ManagerConfig::default());
    let spec = HttpServiceBuilder::new(meta(), "127.0.0.1:0".parse().unwrap())
        .router(|| {
            Router::new().route(
                "/api",
                get(|| async { "hello from the background HTTP service" }),
            )
        })
        .build();

    manager.register(spec).await.expect("register HTTP service");

    let started = manager.start("http-demo").await.expect("start");
    let address = started
        .snapshot
        .metrics
        .as_ref()
        .and_then(|metrics| metrics.get("addr"))
        .and_then(|value| value.as_str())
        .unwrap_or("unknown");

    println!("HTTP service ready at http://{address}/api (health: /health)");
    tokio::time::sleep(Duration::from_secs(2)).await;

    let stopped = manager.stop("http-demo").await.expect("stop");
    println!("stopped: {:?}", stopped.snapshot.phase);
    manager.shutdown().await;
}
