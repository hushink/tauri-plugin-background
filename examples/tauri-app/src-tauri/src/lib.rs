use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tauri_plugin_background::{
    BackgroundBuilder, LogStream, ServiceEvent, ServiceMeta, TaskServiceBuilder,
};

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(
            BackgroundBuilder::<tauri::Wry>::new()
                .register_service(|_app| {
                    let meta = ServiceMeta {
                        id: "heartbeat".into(),
                        name: "Heartbeat".into(),
                        kind: "task".into(),
                        description: Some("Emits a log line every second".into()),
                        tags: vec!["demo".into()],
                    };

                    TaskServiceBuilder::new(meta)
                        .auto_start(true)
                        .task(|ctx| async move {
                            let mut ticker = tokio::time::interval(Duration::from_secs(1));
                            loop {
                                tokio::select! {
                                    _ = ctx.cancel.cancelled() => break,
                                    _ = ticker.tick() => {
                                        let timestamp = now_ms();
                                        ctx.events.emit(ServiceEvent::Log {
                                            id: ctx.id.clone(),
                                            stream: LogStream::Stdout,
                                            line: format!("heartbeat {timestamp}"),
                                            timestamp,
                                        });
                                    }
                                }
                            }
                            Ok(())
                        })
                        .build()
                        .expect("failed to build heartbeat task")
                })
                .build(),
        )
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
