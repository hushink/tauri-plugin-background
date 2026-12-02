# Adapters

Every service is a `Service` implementation wrapped in a `ServiceSpec`. Adapters
are the built-in implementations; custom services only need the core traits.

| Adapter | Feature | Kind | Builder | Declarative JSON |
|---|---|---|---|---|
| Process | `process` | `process` | `ProcessServiceBuilder` | yes |
| Task | `task` | — | `TaskServiceBuilder` | no |
| HTTP server | `http` | — | `HttpServiceBuilder` | no |
| Observe | `observe` | `http-observe` | `ObserveFactory` | yes |
| gRPC client | `grpc-client` | `grpc-client` | `GrpcClientServiceBuilder` | yes |
| WebSocket client | `websocket-client` | `websocket-client` | `WebSocketClientServiceBuilder` | yes |

Builders return `ServiceSpec`, which supports the shared options: dependencies,
health, restart, shutdown, and `auto_start`. See
[Configuration](CONFIGURATION.md).

## Process

Manages a child process: sidecar binary or arbitrary executable.

```rust
use std::time::Duration;
use tauri_plugin_background::{
    ProcessGraceful, ProcessServiceBuilder, ServiceMeta,
};

let spec = ProcessServiceBuilder::new(
    ServiceMeta::new("ml-engine", "ML Engine", "process"),
    "binaries/ml-engine",
)
.args(["--port", "9527"])
.env("MODEL_PATH", "models/model.onnx")
.graceful(ProcessGraceful::Signal { signal: 15 })
.auto_start(true)
.build();
```

Declarative form:

```jsonc
{
  "id": "ml-engine",
  "kind": "process",
  "config": {
    "program": "binaries/ml-engine",
    "sidecar": false,
    "args": ["--port", "9527"],
    "env": { "MODEL_PATH": "models/model.onnx" },
    "cwd": null,
    "captureLogs": true,
    "hidden": true,
    "killTree": true,
    "graceful": { "type": "stdinClose" }
  }
}
```

- `sidecar: true` resolves `program` through Tauri's external-binary path, so the
  binary must also be declared in `bundle.externalBin`.
- `captureLogs` forwards stdout/stderr lines to the service log buffer.
- `hidden` hides the console window on Windows.
- `killTree` kills descendants on force stop.
- `graceful` defaults to `stdinClose` on Windows and `signal { signal: 15 }`
  (SIGTERM) on Unix. `ctrlBreak` is Windows-only.
- When a shared registry is active, the child receives its path in the
  `BACKGROUND_SERVICE_REGISTRY` environment variable.

The process adapter reports the PID, start time, and exit code/signal. Process
exit is observed through `RunningService::wait`, so crashes trigger the restart
policy immediately rather than waiting for a health probe.

## Task

Runs an async closure inside the app runtime.

```rust
use tauri_plugin_background::{LogStream, ServiceEvent, ServiceMeta, TaskServiceBuilder};

let spec = TaskServiceBuilder::new(ServiceMeta::new("sync", "Sync", "task"))
    .auto_start(true)
    .task(|ctx| async move {
        loop {
            tokio::select! {
                _ = ctx.cancel.cancelled() => break,
                _ = tokio::time::sleep(std::time::Duration::from_secs(30)) => {
                    ctx.events.emit(ServiceEvent::Log {
                        id: ctx.id.clone(),
                        stream: LogStream::Stdout,
                        line: "syncing".into(),
                        timestamp: 0,
                    });
                }
            }
        }
        Ok(())
    })
    .build()?;
```

`TaskContext` exposes `id`, `meta`, `cancel`, `events`, and `service()` for
typed-handle publishing. Graceful stop cancels the token and awaits the task;
force stop aborts it. Returning `Ok(())` is a completed exit; returning `Err` is
a failure and follows the restart policy.

## HTTP

Runs an axum server in process. The router factory is called on every start, so
each run gets fresh state.

```rust
use std::net::SocketAddr;
use axum::{routing::get, Router};
use tauri_plugin_background::{HttpServiceBuilder, ServiceMeta};

let spec = HttpServiceBuilder::new(
    ServiceMeta::new("api", "Local API", "http"),
    SocketAddr::from(([127, 0, 0, 1], 0)),
)
.router(|| Router::new().route("/version", get(|| async { "1.0" })))
.health_route("/healthz")
.auto_start(true)
.build();
```

`without_health_route()` disables the default `/health`. The bound address is
reported in the running service's `metrics.addr` (handy with port 0). Stop is
axum graceful shutdown; force stop aborts the server task.

## Observe

Monitors an external backend that the plugin does not own. The service itself
has no process; start performs one probe and fails unless the backend is
healthy. The supervisor then uses the same request for liveness.

```jsonc
{
  "id": "remote-worker",
  "kind": "http-observe",
  "config": {
    "url": "http://127.0.0.1:8080/health",
    "expectedStatus": 200,
    "headers": { "Authorization": "Bearer local" },
    "timeoutMs": 2000,
    "intervalMs": 5000
  }
}
```

`http`/`https` need the `observe` feature. `ws`/`wss` additionally need
`websocket-observe` and are checked with a WebSocket handshake. The plugin does
not own the backend process; it reports health events, applies the configured
restart policy to the observe service itself, and blocks `healthyDependencies`
when the backend is not ready. For WebSocket it only verifies the handshake and
drops the socket after each probe; actual message traffic belongs in the
WebSocket client adapter or your own code.

## gRPC client

The `grpc-probe` feature is the health-check side (standard
`grpc.health.v1.Health/Check`); the `grpc-client` feature below is an actual
managed client connection. The plugin does not host or proxy a gRPC server.

Owns a tonic channel and publishes it as a typed value.

```rust
use tauri_plugin_background::GrpcClientServiceBuilder;

let spec = GrpcClientServiceBuilder::new("downloader", "http://127.0.0.1:50051")
    .connect_timeout(std::time::Duration::from_secs(5))
    .auto_start(true)
    .build()?;
```

Declarative JSON:

```jsonc
{
  "id": "downloader",
  "kind": "grpc-client",
  "config": { "endpoint": "http://127.0.0.1:50051", "connectTimeoutMs": 5000 }
}
```

Resolve the channel with a `ServiceKey<tonic::transport::Channel>` for the same
id, with `Background::typed_service_by_id`, or by type when it is the only
service publishing a channel. Start fails if the initial connection fails.

## WebSocket client

Owns a reconnecting WebSocket connection and publishes a cloneable
`WebSocketClient` handle.

```rust
use std::time::Duration;
use tauri_plugin_background::WebSocketClientServiceBuilder;

let spec = WebSocketClientServiceBuilder::new("feed", "wss://example.test/feed")
    .reconnect(Duration::from_millis(500), Duration::from_secs(30))
    .require_initial_connection(true)
    .auto_start(true)
    .build()?;
```

Configuration keys: `url`, `connectTimeoutMs`, `reconnectMinMs`,
`reconnectMaxMs`, `queueCapacity`, `eventCapacity`,
`requireInitialConnection`.

The handle offers `send_text`, `send_binary`, `subscribe` (broadcast of
`WebSocketEvent`), `is_connected`, and `id`. Sends are queued while the
connection is being re-established; slow event subscribers can miss events.
With `requireInitialConnection: false`, start succeeds even if the first
connection fails and the client keeps retrying. Resolve the handle through a
`ServiceKey<WebSocketClient>` or `typed_service_by_id`.

## Custom services

The core traits are small enough to implement directly:

```rust
use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, RunningInfo, RunningService, Service, ServiceContext,
    ServiceMeta, ServiceSpec, StopMode,
};

struct MyService {
    meta: ServiceMeta,
}

#[async_trait]
impl Service for MyService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        // Publish a typed client/handle if consumers need it.
        // ctx.provide(&MY_KEY, handle.clone())?;

        Ok(Box::new(MyRunning { /* ... */ }))
    }
}

struct MyRunning;

#[async_trait]
impl RunningService for MyRunning {
    async fn stop(&mut self, _mode: StopMode) -> Result<(), BackgroundError> {
        Ok(())
    }

    // Override `wait` when the service can exit on its own. The default
    // never resolves, which is correct for servers.
}
```

Register a `ServiceSpec` directly:

```rust
manager.register(ServiceSpec::new(Arc::new(MyService { meta }))).await?;
```

For closure-only services, `ServiceBuilder` covers dependencies, health,
restart, shutdown, and auto-start:

```rust
let spec = ServiceBuilder::new(ServiceMeta::new("worker", "Worker", "custom"))
    .start(|ctx| async move { Ok(Box::new(MyRunning) as Box<dyn RunningService>) })
    .dependencies(vec![ServiceId::new("database")])
    .auto_start(true)
    .build()?;
```

To make a service available by `kind` (for declarative config, `create`, and
`reload`), implement `ServiceFactory` or use `TypedFactory`:

```rust
use std::sync::Arc;
use tauri_plugin_background::{BackgroundBuilder, TypedFactory};

BackgroundBuilder::<tauri::Wry>::new()
    .register_factory(|_app| {
        Arc::new(
            TypedFactory::new("my-kind", |id: ServiceId, config: MyConfig| {
                Ok(my_spec(id, config))
            })
            .dynamic(),
        )
    })
    // ...
```

`TypedFactory` denies dynamic `create` unless built with `.dynamic()`. Factories
must return a spec whose `meta().id` matches the requested id.

## Publishing typed handles

`ServiceContext` (and `TaskContext`) can publish a `Send + Sync + 'static`
value for the running instance:

- `provide(&ServiceKey<T>, Arc<T>)` requires the key id to match the service id.
- `provide_service(Arc<T>)` publishes by the service's own id, for adapters
  configured at runtime.

Values are visible only while the instance is running and are removed on stop,
failure, restart, or removal. A value published by a superseded start attempt is
rejected with `NOT_READY`. See [API](API.md) for retrieval.
