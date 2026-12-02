#![cfg(feature = "task")]

use std::sync::Arc;

use tauri_plugin_background::{
    EventSink, ManagerConfig, ServiceEvent, ServiceKey, ServiceManager, ServiceMeta,
    TaskServiceBuilder,
};

struct NoopSink;

impl EventSink for NoopSink {
    fn emit(&self, _event: ServiceEvent) {}
}

static CLIENT: ServiceKey<u32> = ServiceKey::new("task");

#[tokio::test]
async fn task_services_can_publish_typed_values() {
    let manager = ServiceManager::new(Arc::new(NoopSink), ManagerConfig::default());
    let spec = TaskServiceBuilder::new(ServiceMeta::new("task", "task", "task"))
        .task(|ctx| async move {
            ctx.provide(&CLIENT, Arc::new(42_u32))?;
            ctx.cancel.cancelled().await;
            Ok(())
        })
        .build()
        .unwrap();

    manager.register(spec).await.unwrap();
    manager.start("task").await.unwrap();

    let value = manager
        .typed_registry()
        .get_ready(&CLIENT)
        .expect("task service should publish its typed value");
    assert_eq!(*value, 42);

    manager.stop("task").await.unwrap();
    assert!(manager.typed_registry().get_ready(&CLIENT).is_none());
}
