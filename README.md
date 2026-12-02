# tauri-plugin-background

[中文文档](README.zh-CN.md)

Long-running background service supervisor for **Tauri 2**. It manages external
processes (sidecars), in-process async tasks, in-process HTTP servers, and fully
custom services behind one typed, non-blocking lifecycle API.

The supervisor owns the state machine, so every service gets the same
preflight, startup readiness, liveness checks, restart/backoff, graceful
shutdown, and force-kill semantics.

- Desktop first: Windows, macOS, Linux (v1).
- Core is Tauri-independent; the Tauri layer is a thin adapter.
- Typed Rust API + generated TypeScript bindings.
- Dependency DAG, hot reload, enable/disable persistence, and per-service ACL
  scopes.
- Cross-process shared-service registry and an authenticated loopback control
  plane.
- Per-service logs, redaction, audit history, metrics, and readiness events.

## Documentation

- [Usage guide](docs/USAGE.md) — end-to-end walkthrough with complete examples
- [Architecture](docs/ARCHITECTURE.md)
- [Configuration](docs/CONFIGURATION.md)
- [Adapters](docs/ADAPTERS.md)
- [Operations](docs/OPERATIONS.md)
- [Rust and TypeScript API](docs/API.md)
- [Security model](SECURITY.md)
- [Contributing](CONTRIBUTING.md)
- [Releasing](docs/RELEASE.md)

## Feature flags

| Feature | Enables |
|---|---|
| `process` | `ProcessFactory` / `ProcessServiceBuilder` for sidecars and arbitrary binaries |
| `task` | `TaskServiceBuilder` for in-process async closures |
| `http` | `HttpServiceBuilder` for an in-process axum server |
| `http-probe` | built-in HTTP health probe using `reqwest` |
| `metrics` | process CPU/memory sampling via `sysinfo` |
| `observe` | `http-observe` adapter for external HTTP backends |
| `websocket-observe` | WebSocket handshake monitoring for `http-observe` |
| `grpc-probe` | standard gRPC health-check probe |
| `grpc-client` | managed gRPC channel service (`grpc-client` kind) |
| `websocket-client` | reconnecting WebSocket client service (`websocket-client` kind) |
| `control` | authenticated loopback control server/client and `/metrics` |
| `tracing` | structured lifecycle events via the `tracing` crate (no subscriber is installed) |

Features are opt-in. `default = []`. MSRV is Rust **1.95**.

## Install

```toml
[dependencies]
tauri-plugin-background = { version = "0.1", features = ["process", "task"] }
```

```sh
pnpm add tauri-plugin-background
```

## Quick start

### 1. Register the plugin

```rust
use tauri_plugin_background::{
    BackgroundBuilder, LogStream, ServiceEvent, ServiceMeta, TaskServiceBuilder,
};

tauri::Builder::default()
    .plugin(
        BackgroundBuilder::<tauri::Wry>::new()
            .register_service(|_app| {
                let meta = ServiceMeta {
                    id: "heartbeat".into(),
                    name: "Heartbeat".into(),
                    kind: "task".into(),
                    description: None,
                    tags: vec![],
                };

                TaskServiceBuilder::new(meta)
                    .auto_start(true)
                    .task(|ctx| async move {
                        let mut ticker = tokio::time::interval(std::time::Duration::from_secs(1));
                        loop {
                            tokio::select! {
                                _ = ctx.cancel.cancelled() => break,
                                _ = ticker.tick() => {
                                    ctx.events.emit(ServiceEvent::Log {
                                        id: ctx.id.clone(),
                                        stream: LogStream::Stdout,
                                        line: "heartbeat".into(),
                                        timestamp: 0,
                                    });
                                }
                            }
                        }
                        Ok(())
                    })
                    .build()
                    .expect("task config")
            })
            .build(),
    )
    .run(tauri::generate_context!())
    .expect("error while running tauri application");
```

### 2. Permissions

Add the plugin to your capability:

```json
{
  "permissions": ["background:default"]
}
```

`background:default` allows read-only visibility (`list`, `status`,
`readiness`, `logs`, `metrics`, `history`, `state`, `states`,
`shared_services`, `shared_service`) plus `start`, `stop`, and `restart`.
Destructive, dynamic, or payload-changing operations require separate
permissions such as `background:allow-kill`, `background:allow-create`, or
`background:allow-reload`. See [Configuration](docs/CONFIGURATION.md) for
per-service command scopes.

### 3. Rust API

```rust
use tauri_plugin_background::BackgroundExt;

let background = app.background();
let started = background.start("heartbeat").await?;
let services = background.list().await;
```

### 4. TypeScript API

```ts
import {
  getServiceLogs,
  listServices,
  startService,
  stopService,
  onServiceStatus,
  onServiceLog
} from 'tauri-plugin-background'

await startService('heartbeat')
const services = await listServices()
const recent = await getServiceLogs('heartbeat', 50)
const unlisten = await onServiceStatus(({ snapshot }) => console.log(snapshot))
```

## Code-first and declarative services

Services can be registered in Rust with builders (task, process, HTTP, custom
`Service`, or a `ServiceFactory`) or declared in `tauri.conf.json` /
a watched JSON config file. Dependencies, health probes, restart policies,
shutdown budgets, and log settings are shared by both paths.

- [Configuration](docs/CONFIGURATION.md): `BackgroundConfig`, `ServiceConfig`,
  dependencies, probes, restart/backoff, hot reload, persistence, defaults.
- [Adapters](docs/ADAPTERS.md): process, task, HTTP, observe, gRPC, WebSocket,
  and custom service implementation.
- [Operations](docs/OPERATIONS.md): logs, redaction, metrics, audit history,
  enable/disable, shared registry, and the control plane.
- [API](docs/API.md): typed handles, commands, events, and TypeScript bindings.

## Development

```sh
cargo fmt --all -- --check
cargo clippy --all-features --all-targets -- -D warnings
cargo test --all-features
pnpm typecheck
pnpm build
```

Runnable examples live in `examples/`. See [CONTRIBUTING.md](CONTRIBUTING.md)
for TDD, bindings, and release rules.

## License

MIT OR Apache-2.0.
