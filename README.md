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
- Events are typed; process stdout/stderr streaming is bounded and best-effort.
- `dependsOn` dependency DAG: dependencies start first, dependents stop first.
- Runtime reload replaces a service definition without restarting the app.
- Per-service log ring buffer, rotation, disk history, and cursor queries.
- Per-service metrics (CPU/memory for processes) and audit history.
- Enable/disable persistence, watched config files, and per-service ACL scopes.
- Cross-process shared-service registry: resolve a resident service (for example
  a model/inference server) from another process without loading the model twice.
- `ServiceKey<T>` in-process typed handles: commands receive an `Arc<T>` for a
  specific service with compile-time ID/type binding.
- Observe-only HTTP/WebSocket backends, gRPC health probes, and real managed
  gRPC/WebSocket client adapters.
- Authenticated loopback control plane for cross-process management, persisted
  desired state, transactional config apply, and log redaction.

## Documentation

- [Architecture](docs/ARCHITECTURE.md)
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
`shared_services`, `shared_service`) plus `start`, `stop`, and `restart`. Destructive, dynamic, or payload-changing
operations are separate:

- `background:allow-kill`
- `background:allow-stop-all`
- `background:allow-create`
- `background:allow-remove`
- `background:allow-reload`
- `background:allow-reload-config`
- `background:allow-clear-logs`
- `background:allow-clear-history`
- `background:allow-enable`
- `background:allow-disable`

Commands that target one service accept a Tauri command scope:

```json
{
  "permissions": [
    {
      "identifier": "background:allow-start",
      "allow": [{ "id": "inference-service" }]
    },
    {
      "identifier": "background:allow-stop",
      "allow": [{ "id": "*" }],
      "deny": [{ "id": "database" }]
    }
  ]
}
```

An empty scope is unrestricted (backward compatible). `list`, `states`, and
`stop_all` are filtered by the same scope.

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

## Code-first services (no declarative config)

`plugins.background.services` is optional. You can construct every service in
Rust with the builders; `tauri.conf.json` then only needs the capability:

```json
{ "permissions": ["background:default", "background:allow-kill"] }
```

### Register task, process, and HTTP services in code

```rust
use std::sync::Arc;
use tauri::Manager;
use tauri_plugin_background::{
    BackgroundBuilder, HttpServiceBuilder, ProcessGraceful, ProcessServiceBuilder,
    ServiceMeta, TaskServiceBuilder,
};

fn meta(id: &str, kind: &str) -> ServiceMeta {
    ServiceMeta {
        id: id.into(),
        name: id.into(),
        kind: kind.into(),
        description: None,
        tags: vec![],
    }
}

tauri::Builder::default()
    .plugin(
        BackgroundBuilder::<tauri::Wry>::new()
            // In-process async task
            .register_service(|_app| {
                TaskServiceBuilder::new(meta("worker", "task"))
                    .auto_start(true)
                    .task(|ctx| async move {
                        let mut ticker = tokio::time::interval(
                            std::time::Duration::from_secs(1),
                        );
                        loop {
                            tokio::select! {
                                _ = ctx.cancel.cancelled() => break,
                                _ = ticker.tick() => { /* do work */ }
                            }
                        }
                        Ok(())
                    })
                    .build()
                    .expect("worker task")
            })
            // External process / sidecar
            .register_service(|app| {
                let program = app
                    .path()
                    .resolve_external_bin("model-server")
                    .expect("sidecar binary");
                ProcessServiceBuilder::new(meta("model-server", "process"), program)
                    .args(["--port", "9527"])
                    .env("RUST_LOG", "info")
                    .capture_logs(true)
                    .graceful(ProcessGraceful::StdinClose)
                    .auto_start(true)
                    .build()
            })
            // In-process axum server
            .register_service(|_app| {
                HttpServiceBuilder::new(
                    meta("admin-api", "http"),
                    "127.0.0.1:3001".parse().unwrap(),
                )
                .router(|| {
                    axum::Router::new().route(
                        "/api",
                        axum::routing::get(|| async { "ok" }),
                    )
                })
                .build()
            })
            .build(),
    )
    .run(tauri::generate_context!())
    .expect("error while running tauri application");
```

`register_service` closures run during setup, so they can resolve app paths,
read app state, and capture configuration. The same services can be declared in
`tauri.conf.json`; code-first registration is fully equivalent.

### Dependencies and policies in code

Builders return a `ServiceSpec`; all policies are public/chainable:

```rust
use std::time::Duration;
use tauri_plugin_background::{
    BackoffPolicy, HealthSpec, RestartPolicy, ServiceId, ShutdownPolicy,
    TaskServiceBuilder,
};

let api = TaskServiceBuilder::new(meta("api", "task"))
    .task(|ctx| async move { /* ... */ Ok(()) })
    .build()?
    .with_dependencies(vec![ServiceId::new("model-server")])
    .with_auto_start(true)
    .with_restart(RestartPolicy::OnFailure)
    .with_backoff(BackoffPolicy {
        initial: Duration::from_millis(500),
        ..BackoffPolicy::default()
    })
    .with_health(HealthSpec::new(Arc::new(my_health_probe())))
    .with_shutdown(ShutdownPolicy {
        graceful_timeout: Duration::from_secs(5),
        force_timeout: Duration::from_secs(2),
    });

app.background().manager().register(api).await?;
```

A service can also publish a cross-process `share` contract from code:

```rust
use tauri_plugin_background::ShareConfig;

let mut spec = ProcessServiceBuilder::new(meta("model-server", "process"), program)
    .args(["--port", "9527"])
    .build();
spec.share = Some(ShareConfig {
    name: Some("model".into()),
    protocol: "http".into(),
    endpoint: "http://127.0.0.1:9527".into(),
    metadata: None,
});
```

### Custom `Service` and dynamic factories

Register a hand-written service directly:

```rust
.register_service(|_app| ServiceSpec::new(Arc::new(MyService::new())))
```

For runtime `create`, implement a factory and opt in explicitly:

```rust
use tauri_plugin_background::{
    ServiceFactory, ServiceId, ServiceMeta, ServiceSpec,
};

fn meta_for(id: ServiceId, name: &str) -> ServiceMeta {
    ServiceMeta {
        id,
        name: name.into(),
        kind: "worker".into(),
        description: None,
        tags: vec![],
    }
}

struct WorkerFactory;

impl ServiceFactory for WorkerFactory {
    fn kind(&self) -> &'static str { "worker" }

    // Required for the `create` IPC command.
    fn allows_dynamic_create(&self) -> bool { true }

    fn create(
        &self,
        id: ServiceId,
        config: serde_json::Value,
    ) -> Result<ServiceSpec, tauri_plugin_background::BackgroundError> {
        let name = config["name"].as_str().unwrap_or("worker");
        TaskServiceBuilder::new(meta_for(id, name))
            .task(|ctx| async move { /* ... */ Ok(()) })
            .build()
    }
}

// Register the factory during plugin setup:
BackgroundBuilder::<tauri::Wry>::new()
    .register_factory(|_app| Arc::new(WorkerFactory))
    .build();

// Later, from Rust:
let background = app.background();
let snapshot = background
    .create(ServiceId::new("worker-2"), "worker", serde_json::json!({
        "name": "worker-2"
    }))
    .await?;
```

### Control and observability from Rust

```rust
use tauri_plugin_background::BackgroundExt;

let background = app.background();
background.start("api").await?;
let logs = background.logs("api", Some(100)).await?;
let metrics = background.metrics("api").await?;
let history = background.history("api", None).await?;
background.reload("api", new_spec).await?;
background.disable("model-server").await?;
background.enable("model-server").await?;
```

For the typed in-process access used by commands, see
[In-process typed services](#in-process-typed-services).

Runnable code-first examples:

- `examples/tauri-app` — Tauri app with a code-registered auto-start task.
- `examples/process_service.rs` — process service built with `ProcessServiceBuilder`.
- `examples/http_service.rs` — in-process axum server built in code.
- `examples/custom_service.rs` — hand-written `Service` + `RunningService`.

## Declarative `process` services

With the `process` feature enabled, the plugin registers a declarative
`process` factory. You can define services in `tauri.conf.json`:

```jsonc
{
  "plugins": {
    "background": {
      "maxConcurrentStarts": 8,
      "shutdownTimeoutMs": 10000,
      "logCapacity": 500,
      "historyCapacity": 200,
      "logBatchMs": 0,
      "logBatchMax": 256,
      "logDir": "background-logs",
      "logMaxFileBytes": 10000000,
      "stateFile": "background-state.json",
      "configFile": "background-services.json",
      "configWatchIntervalMs": 1000,
      "sharedRegistryPath": "background-services-registry.json",
      "sharedRegistryHeartbeatMs": 5000,
      "services": [
        {
          "id": "ml-engine",
          "kind": "process",
          "name": "ML Engine",
          "autoStart": true,
          "config": {
            "program": "binaries/ml-engine",
            "sidecar": true,
            "args": ["--port", "9527"],
            "env": { "RUST_LOG": "info" },
            "captureLogs": true,
            "hidden": true,
            "killTree": true,
            "graceful": { "type": "stdinClose" }
          },
          "preflight": {
            "timeoutMs": 15000,
            "checks": [
              { "type": "fileExists", "path": "binaries/ml-engine" },
              { "type": "portFree", "host": "127.0.0.1", "port": 9527 }
            ]
          },
          "health": {
            "probe": {
              "type": "http",
              "url": "http://127.0.0.1:9527/health",
              "expectedStatus": 200
            },
            "startupTimeoutMs": 30000,
            "intervalMs": 10000,
            "timeoutMs": 3000,
            "failureThreshold": 3,
            "successThreshold": 1
          },
          "restart": {
            "policy": "onFailure",
            "initialDelayMs": 500,
            "multiplier": 2.0,
            "maxDelayMs": 30000,
            "jitter": 0.2,
            "maxAttempts": 5,
            "resetAfterMs": 60000
          },
          "shutdown": {
            "gracefulTimeoutMs": 5000,
            "forceTimeoutMs": 2000
          }
        }
      ]
    }
  }
}
```

`sidecar: true` resolves `program` through Tauri's `externalBin` resolver. Add
the binary to your bundle's `externalBin`; no shell plugin or shell permission is
required.

Graceful strategies:

```jsonc
{ "type": "stdinClose" }
{ "type": "signal", "signal": 15 }
{ "type": "ctrlBreak" }
{ "type": "none" }
```

Defaults: `SIGTERM` on Unix, `stdinClose` on Windows. Force stop always kills
the process tree (Windows Job Object / Unix process group).

## Dependencies

Declare a DAG with `dependsOn`. Starting a dependent starts its dependencies
first and waits for each to reach `running`:

```jsonc
{
  "services": [
    { "id": "database", "kind": "process", "config": { "program": "db" } },
    { "id": "api", "kind": "process", "dependsOn": ["database"], "autoStart": true }
  ]
}
```

- `start("api")` starts `database`, waits for readiness, then starts `api`.
- `autoStart` on a dependent pulls in its dependencies; dependencies do not
  need `autoStart` themselves.
- `stop`/`kill` stop active dependents first, recursively. `remove` and
  `reload` reject services with active dependents.
- Config validation rejects unknown dependencies and cycles; code-defined specs
  are also guarded at runtime.
- `healthyDependencies` (code: `.with_healthy_dependencies(...)` /
  `.healthy_dependencies(...)`) additionally waits for `health == healthy`
  before starting the dependent. A health requirement is opt-in, must also be in
  `dependsOn`, and fails with `INVALID_CONFIG` if the dependency has no probe.
- `restart` restarts active transitive dependents by default, so they
  reinitialize against the new instance. Automatic crash recovery does the same
  after the dependency is `running` again. Set `restartDependents: false` (code:
  `.with_restart_dependents(false)`) to leave dependents untouched.
- A dependency that is already restarting is awaited for up to
  `ManagerConfig::dependency_timeout` (60s default).

## Hot reload

Reload replaces a service definition. A running service is stopped, the old
actor is discarded, the new spec is registered, and the service is started
again; a stopped or failed service stays stopped.

```rust
let snapshot = background.reload("api", new_spec).await?;
// or build the spec from a registered factory
let snapshot = background.reload_from_factory("api".into(), "process", config).await?;
```

```ts
import { reloadService } from 'tauri-plugin-background'

const snapshot = await reloadService('api', 'process', { program: 'api-v2' })
```

Requires `background:allow-reload`. Reload is rejected while the service is
starting/stopping or while it has active dependents. There is no rollback: if
the replacement fails to start it remains registered in `failed`.

## Logs

Every service has a bounded in-memory ring (`logCapacity`, default 500 lines
per service). The supervisor and adapters emit the same typed log events, and
the plugin records them before forwarding to the frontend, so a slow webview
cannot lose the in-memory history.

Set `logBatchMs` (milliseconds, default `0`) to coalesce log lines into
`background://log-batch` events instead of one `background://log` event per
line. A batch flushes at the interval, at `logBatchMax` (default 256) lines, or
on shutdown; `onServiceLogBatch` receives `{ entries, dropped }`.

```rust
let lines = background.logs("api", Some(100)).await?; // newest 100
background.clear_logs("api").await?;
```

```ts
const lines = await getServiceLogs('api', 100)
await clearServiceLogs('api')
```

`logs` is in `background:default`; `clear_logs` requires
`background:allow-clear-logs`. Clearing only affects memory. Set `logDir` to
also append JSON-lines files:

- Relative `logDir` resolves under Tauri's app log directory.
- Each service writes `<sanitized-id>.log`; ids with characters outside
  `[A-Za-z0-9_-]` get a stable hash suffix (for example `svc/evil` ->
  `svc_evil-<hash>.log`) so two ids cannot share a file. One
  `{ id, stream, line, timestamp }` object is written per line. Files written
  by older versions under the legacy sanitized name are not migrated
  automatically.
- Files rotate at `logMaxFileBytes` (default 10 MB), keeping one
  `<sanitized-id>.1.log` backup. `0` disables rotation.
- On the first query after a restart, the tail of both files is loaded into the
  memory ring. `clear_logs` suppresses disk reload for the rest of the process.
- File writes run on a dedicated thread with a bounded queue; buffered writes
  are flushed every 50 ms, on rotation, and when the writer exits. If the queue
  is full the line remains in memory but may not reach disk.
- `getServiceLogs(id, limit?, after?)` supports an exclusive millisecond cursor;
  with `after`, the oldest lines newer than the cursor are returned.
- Stored timestamps are strictly increasing per service: a line observed in
  the same millisecond as its predecessor (or after a wall-clock rollback) is
  advanced by 1 ms, so advancing the cursor never skips a line.

### Log redaction

Log lines are redacted before they enter the memory ring, log files, or Tauri
events. The secure default is enabled: values following `password`, `passwd`,
`secret`, `token`, `api_key`, `apikey`, `access_token`, `refresh_token`, and
`authorization` (including `Bearer` values) are replaced with `[REDACTED]`.

```jsonc
"logRedaction": {
  "enabled": true,
  "patterns": ["known-literal-secret"]
}
```

Set `"enabled": false` to store raw lines. Unknown fields inside `logRedaction`
(for example `"enable"`) are rejected at startup instead of silently falling
back to the secure default. Redaction is applied at the plugin's event sink, so
direct `LogBuffer` users remain responsible for their own policy.

## Metrics and audit history

`metrics` returns lifecycle counters plus live process values when both
`process` and `metrics` features are enabled:

```ts
const metrics = await getServiceMetrics('inference-service')
// { pid, uptimeMs, restartCount, lastExitCode, cpuPercent, memoryBytes, ... }
```

`history` is a bounded audit trail (`historyCapacity`, default 200 per service)
of status, health, restart, and exit events; log lines stay in the log buffer.
`clearHistory` only affects memory.

With the `control` feature, the control server also exposes an authenticated
Prometheus text endpoint at `GET /metrics` (same bearer token as control
requests). It reports `background_service_up`,
`background_service_restart_attempt`, `background_service_health`, and
`background_service_uptime_ms` for every registered service:

```rust
use tauri_plugin_background::control_plane::ControlClient;

let client = ControlClient::discover(registry_path)?;
println!("{}", client.metrics_text().await?);
```

Resource limits are explicit: `maxServices` (default 1024, registration beyond
it fails with `LIMIT_EXCEEDED`), `maxConcurrentStarts`, `logCapacity`,
`historyCapacity`, and the adapter queue capacities.

## Tracing

Enable the `tracing` feature to emit structured lifecycle events with a
`service` field: `service registered`, `service ready`, `service failed`,
`service restart scheduled`, and `service stopped`. The plugin does not install
a subscriber; configure one in the host application.

## Enable / disable persistence

`disable` stops a service, persists the flag, and makes `start`/`restart` fail
with `DISABLED`; auto-start skips disabled services. `enable` clears the flag and
the `stopped` intent recorded by `disable`, so `autoStart` applies again on the
next launch; it does not start the service immediately.

```ts
await disableService('inference-service')
await enableService('inference-service')
```

Set `stateFile` (relative to the app config directory) to persist the disabled
set across restarts. Without it, the state is in-memory only.

`stateFile` also persists each service's desired lifecycle state. Explicit
`start`/`restart` records `running`; explicit `stop`/`kill` records `stopped`;
graceful app shutdown preserves the previous intent instead of overwriting it.
When the plugin's `Ready` handler calls `autoStartAll`:

- services recorded as `running` start even if `autoStart` is `false`,
- services recorded as `stopped` stay stopped even if `autoStart` is `true`,
- otherwise the spec's `autoStart` flag applies.

This makes an explicit user stop durable across app restarts. `remove` clears
the stored desired state.

## Config-file hot reload

Set `configFile` to a JSON file containing `{ "services": [...] }` (the same
`ServiceConfig` shape). The file is polled at `configWatchIntervalMs` (default
1000 ms). Changes are diffed and applied atomically after all new specs build:

- added services are registered (auto-start is honored),
- changed services are replaced; a service the user explicitly stopped stays
  stopped even if its changed spec has `autoStart: true` (call `start` to revive
  it),
- removed services are discarded,
- active dependents are stopped and restarted with their dependency.

Apply is transactional: if registration or a replacement start fails, the
previous specs are restored, previously active services are started again, and
the persisted disabled/desired state is rolled back. `reload` of a single
service remains non-transactional (a failed replacement stays registered in
`failed`).

Each apply emits `background://config` with `{ path, ok, error?, at }`.
File-managed services are reconciled through the managed-service API; embedded
or code-defined services cannot be changed through this file.

Use `reloadServiceConfig(service)` to hot-replace one service with a full
`ServiceConfig` (preflight, health, restart, shutdown, dependencies) over IPC.

## Cross-process shared services

A resident service can publish a stable endpoint so other processes connect to
the same instance instead of loading a model or resource again:

```jsonc
{
  "id": "inference-service",
  "kind": "process",
  "config": { "program": "model-server", "args": ["--port", "9527"] },
  "share": {
    "name": "model",
    "protocol": "http",
    "endpoint": "http://127.0.0.1:9527",
    "metadata": { "model": "my-model" }
  }
}
```

The supervisor writes `<app data>/background-services.json` (override with
`sharedRegistryPath`) atomically and refreshes a heartbeat every
`sharedRegistryHeartbeatMs` (default 5000). Entries include the service id,
alias, protocol, endpoint, PID, phase, health, metadata, and `updatedAt`.
Stopped services remain visible with `phase: "stopped"`; app shutdown clears the
entries. If the owner crashes, clients can use `SharedRegistrySnapshot::isStale`
to ignore the file. Readers reject registry files whose `version` does not match
the supported schema.

The registry publishes discovery metadata (`protocol` is a hint) and does not
proxy or tunnel HTTP/gRPC/WebSocket traffic. The target service must expose the
endpoint itself.

Other Rust processes can use the Tauri-independent helpers:

```rust
let registry = std::env::var("BACKGROUND_SERVICE_REGISTRY")?;
let endpoint = resolve_shared_service(registry, "model")?.unwrap();
```

Managed child processes automatically receive `BACKGROUND_SERVICE_REGISTRY`.
Frontend code can call `getSharedServices()` / `resolveSharedService('model')`.

Use a single supervisor process (for example `tauri-plugin-single-instance`) as
the registry owner; client processes should discover rather than start a second
copy. The registry is guarded by a sibling `<registry>.lock` owner lease:
starting a second live owner fails, and a lock whose heartbeat stopped is
reclaimed after `max(3 × heartbeat, 1s)`.

## Local control plane

With the `control` feature, the owning process can expose an authenticated
loopback HTTP control server. Enable it in the plugin config:

```jsonc
{
  "control": {
    "enabled": true,
    "bind": "127.0.0.1:0",
    "staleAfterMs": 30000,
    "heartbeatMs": 5000
  }
}
```

Enabling control also creates the shared registry so the discovery file has a
stable location. The server writes `<registry>.control.json` beside the registry
with the URL, owner PID, freshness timestamp, and a random bearer token
(`0600` on Unix). Only loopback binds are accepted. A fresh discovery file
owned by another live server makes startup fail with `BUSY`, enforcing one live
owner; stale files are replaced.

Other local processes can drive the same supervisor:

```rust
use tauri_plugin_background::control_plane::ControlClient;

let client = ControlClient::discover(registry_path)?;
let running = client.start("inference-service").await?;
let snapshots = client.list().await?;
let metrics = client.metrics_text().await?;
client.stop("inference-service").await?;
```

The client sends `Authorization: Bearer <token>` and supports
`list`, `status`, `start`, `stop`, `restart`, `kill`, `logs`, `metrics`,
`states`, and the Prometheus endpoint. Requests without the token fail with
`PERMISSION_DENIED`. The discovery file is removed on graceful shutdown, and
clients reject stale endpoints (`NOT_FOUND`). The control plane is local-only;
do not reverse-proxy or expose it publicly.

## Observe-only backends

With the `observe` feature, the built-in `http-observe` kind monitors an external
backend without owning its process:

```jsonc
{
  "id": "remote-api",
  "kind": "http-observe",
  "config": {
    "url": "http://127.0.0.1:8080/health",
    "expectedStatus": 200,
    "intervalMs": 5000,
    "timeoutMs": 3000
  }
}
```

Enable `websocket-observe` for `ws://` / `wss://` URLs (a successful handshake is
the probe). Start fails if the backend is unhealthy; the supervisor then emits
health events and applies the configured restart policy.

**Scope:** this is monitoring only. The plugin does not implement a WebSocket
server, a general WebSocket client, message pub/sub, or inference transport.
For WebSocket it connects, verifies the handshake, and drops the socket on every
probe. The backend must already exist; use `share`, a typed client, or your own
adapter for actual traffic.

## gRPC health probes

With `grpc-probe`, health checks use the standard
`grpc.health.v1.Health/Check` service.

**Scope:** this is a health probe only. The plugin does not host a gRPC server,
proxy gRPC traffic, or generate clients for your service. The gRPC backend is
your own process/service; use a typed in-process client or the shared registry
for actual calls.

```jsonc
"health": {
  "probe": {
    "type": "grpc",
    "url": "http://127.0.0.1:50051",
    "service": "inference.Model",
    "timeoutMs": 2000
  },
  "failureThreshold": 3
}
```

## Managed gRPC channels

The `grpc-client` feature is a real client adapter, not a probe. It connects to
an endpoint eagerly, publishes a ready [`tonic::transport::Channel`], and keeps
the service alive until stopped:

```rust
use tauri_plugin_background::{GrpcClientServiceBuilder, ServiceId};

let spec = GrpcClientServiceBuilder::new(
    ServiceId::new("inference-client"),
    "http://127.0.0.1:50051",
)
.connect_timeout(std::time::Duration::from_secs(3))
.build()?;
```

It is also available as the declarative `grpc-client` kind:

```jsonc
{
  "id": "inference-client",
  "kind": "grpc-client",
  "config": { "endpoint": "http://127.0.0.1:50051", "connectTimeoutMs": 3000 }
}
```

The channel is published as a typed value under the service id. Resolve it with
a matching `ServiceKey<Channel>`, `background.typed_service_by_id::<Channel>(id)`,
or `TypedService<Channel>` when only one service publishes a channel. Initial
connection failure fails the start with `START_FAILED`; the channel is removed
from the registry on stop/restart/failure.

## Managed WebSocket clients

The `websocket-client` feature owns a reconnecting connection and publishes a
cloneable `WebSocketClient` handle:

```rust
use tauri_plugin_background::{ServiceId, WebSocketClientServiceBuilder};

let spec = WebSocketClientServiceBuilder::new(
    ServiceId::new("events"),
    "wss://example.invalid/events",
)
.connect_timeout(std::time::Duration::from_secs(3))
.reconnect(
    std::time::Duration::from_millis(500),
    std::time::Duration::from_secs(30),
)
.require_initial_connection(true)
.build()?;
```

Declarative form (`websocket-client` kind) accepts `url`, `connectTimeoutMs`,
`reconnectMinMs`, `reconnectMaxMs`, `queueCapacity`, `eventCapacity`, and
`requireInitialConnection`.

```rust
let client = background.typed_service_by_id::<WebSocketClient>("events").await?;
let mut events = client.subscribe();
client.send_text(r#"{"ping":true}"#).await?;
```

- Text/binary sends are queued while reconnecting; `is_connected()` exposes the
  current state.
- `subscribe()` receives `Connected`, `Disconnected { reason }`, `Text`,
  `Binary`, and `Closed` events. Slow subscribers may miss events.
- With `requireInitialConnection: true` (default), start fails if the first
  connection fails. Set it to `false` to start disconnected and reconnect in
  the background.
- Stop cancels the connection loop and closes the socket; the handle is removed
  from the typed registry.

## Probes are optional

`preflight` and `health` are both optional. Without a health probe:

- the service becomes `running` as soon as `Service::start` returns / the process
  is spawned; there is no application-level readiness wait,
- exit detection and `Never` / `OnFailure` / `Always` restart policies still work,
- `OnUnhealthy` is rejected at validation time because it requires a probe,
- the snapshot may report nominal `healthy` from the successful start, but no
  periodic liveness check is performed.

Add a startup probe (for example `tcp`/`http`/`grpc`) if dependents must wait for
an actual backend readiness signal, and a liveness probe if a hung but
still-alive backend should be detected. `websocket-observe` and `grpc-probe`
features have no effect unless enabled/used.

Within `health`, `probe` is the liveness probe and the default for startup and
readiness. Set `startupProbe` to use a different check while starting, and
`readinessProbe` to gate `healthyDependencies` independently. Readiness only
controls dependent starts; it never restarts the service. Observe it with
`getServiceReadiness(id)` or the `background://readiness` event.

## Additional preflight checks

`dirExists` checks a directory (relative paths resolve beside resources);
`env` checks that an environment variable exists and optionally equals a value:

```jsonc
{ "type": "dirExists", "path": "models" },
{ "type": "env", "name": "MODEL_PATH", "value": "models/model.onnx" }
```

## Task and HTTP services

`task` and `http` are code-defined because they carry closures/routers. Define a
typed factory (or a code-defined service) and reference it from config if you
need file-driven instances:

```rust
let service = TaskServiceBuilder::new(meta)
    .task(|ctx| async move { /* ... */ Ok(()) })
    .build()?;
```

```rust
let service = HttpServiceBuilder::new(meta, "127.0.0.1:3001".parse()?)
    .router(|| axum::Router::new().route("/api", axum::routing::get(|| async { "ok" })))
    .build();
```

`HttpServiceBuilder` adds a `/health` route by default; disable it with
`.without_health_route()` if your router already defines that path.

## Custom services

Implement `Service` + `RunningService` from the core:

```rust
#[async_trait::async_trait]
impl Service for MyService {
    fn meta(&self) -> &ServiceMeta;
    async fn start(&self, ctx: &ServiceContext)
        -> Result<Box<dyn RunningService>, BackgroundError>;
}

#[async_trait::async_trait]
impl RunningService for MyRunning {
    async fn stop(&mut self, mode: StopMode) -> Result<(), BackgroundError>;
    async fn wait(&mut self) -> ServiceExit;
    fn info(&self) -> RunningInfo;
}
```

Register it with `.register_service(...)` or expose a `ServiceFactory` for JSON
config/dynamic creation.

## In-process typed services

Commands often need a specific resident service directly, without IPC/stringly
typed lookups. Publish a client/handle during `start` with a `ServiceKey<T>`:

```rust
use std::sync::Arc;
use tauri::State;
use tauri_plugin_background::{
    Background, ServiceKey, TaskServiceBuilder,
};

pub struct ModelClient { /* gRPC/HTTP client, model handle, ... */ }

static MODEL: ServiceKey<ModelClient> = ServiceKey::new("inference-service");

let service = TaskServiceBuilder::new(meta)
    .task(|ctx| async move {
        let client = Arc::new(ModelClient::connect().await?);
        ctx.provide(&MODEL, client.clone())?;
        // keep the resident service alive using the same client
        ctx.cancel.cancelled().await;
        Ok(())
    })
    .build()?;

#[tauri::command]
async fn infer(
    background: State<'_, Background<tauri::Wry>>,
    prompt: String,
) -> Result<Vec<f32>, String> {
    let client = background
        .typed_service(&MODEL)
        .await
        .map_err(|error| error.to_string())?;
    client.infer(&prompt).await.map_err(|error| error.to_string())
}
```

For convenience, when exactly one running service publishes a given type, the
`TypedService<T>` command argument resolves it without naming a key:

```rust
use tauri_plugin_background::TypedService;

#[tauri::command]
async fn infer_typed(
    client: TypedService<ModelClient>,
    prompt: String,
) -> Result<Vec<f32>, String> {
    client.infer(&prompt).await.map_err(|error| error.to_string())
}
```

- `ServiceKey<T>` binds the service id **and** the value type at compile time:
  asking for the wrong type or the wrong service id does not compile.
- `TypedService<T>` is type-only: it succeeds only when exactly one **ready**
  service published `T`. Zero matches return "not found"; multiple matches
  return an ambiguity error instead of silently picking one. Use an explicit
  `ServiceKey` when multiple services can publish the same type.
- Lookups are phase-checked: the service must be `running`; otherwise the
  command gets `NOT_READY`. A running service that did not publish the value
  yields `NOT_FOUND`.
- Published values are removed automatically on stop, failure, restart, reload,
  or removal. Start generations prevent a cancelled start from publishing a
  stale client after a newer run has started.
- A service can publish multiple typed values using different keys, as long as
  each key's id matches the service id.
- Runtime-configured adapters can call `ctx.provide_service(value)` without a
  static key; retrieve the value by id with
  `background.typed_service_by_id::<T>(id).await?` or from the registry with
  `get_ready_by_id`.
- This is separate from the cross-process registry: typed handles are fast
  in-process `Arc<T>` access for commands; `share` is for other processes.

## Commands

| Command | Arguments | Returns |
|---|---|---|
| `plugin:background\|start` | `{ id }` | `{ outcome, snapshot }` |
| `plugin:background\|stop` | `{ id }` | `{ outcome, snapshot }` |
| `plugin:background\|restart` | `{ id }` | `{ outcome, snapshot }` |
| `plugin:background\|kill` | `{ id }` | `{ outcome, snapshot }` |
| `plugin:background\|status` | `{ id }` | `ServiceSnapshot` |
| `plugin:background\|readiness` | `{ id }` | `HealthStatus` |
| `plugin:background\|list` | — | `ServiceSnapshot[]` |
| `plugin:background\|stop_all` | — | `StopAllResult[]` |
| `plugin:background\|create` | `{ id, kind, config }` | `ServiceSnapshot` |
| `plugin:background\|remove` | `{ id }` | — |
| `plugin:background\|reload` | `{ id, kind, config }` | `ServiceSnapshot` |
| `plugin:background\|reload_config` | `{ service }` | `ServiceSnapshot` |
| `plugin:background\|logs` | `{ id, limit?, after? }` | `ServiceLog[]` |
| `plugin:background\|clear_logs` | `{ id }` | — |
| `plugin:background\|metrics` | `{ id }` | `ServiceMetrics` |
| `plugin:background\|history` | `{ id, limit? }` | `ServiceAuditEntry[]` |
| `plugin:background\|clear_history` | `{ id }` | — |
| `plugin:background\|enable` | `{ id }` | `ServiceControlState` |
| `plugin:background\|disable` | `{ id }` | `ServiceControlState` |
| `plugin:background\|state` | `{ id }` | `ServiceControlState` |
| `plugin:background\|states` | — | `ServiceControlState[]` |
| `plugin:background\|shared_services` | — | `SharedServiceEndpoint[]` |
| `plugin:background\|shared_service` | `{ name }` | `SharedServiceEndpoint \| null` |

## Events

| Event | Payload |
|---|---|
| `background://status` | `{ snapshot }` |
| `background://health` | `{ id, health, message?, checkedAt }` |
| `background://readiness` | `{ id, readiness, message?, checkedAt }` |
| `background://log` | `{ id, stream, line, timestamp }` or `{ id, dropped, timestamp }` |
| `background://log-batch` | `{ entries: [{ id, stream, line, timestamp }], dropped? }` when `logBatchMs > 0` |
| `background://restart` | `{ id, attempt, delayMs, nextRestartAt, reason }` |
| `background://exit` | `{ id, exit, willRestart }` |
| `background://config` | `{ path, ok, error?, at }` |

## Lifecycle defaults

| Setting | Default |
|---|---|
| preflight per-check / total | 5s / 15s |
| backend start timeout | 15s |
| startup probe timeout | 30s |
| health interval / timeout | 10s / 3s |
| health failure / success threshold | 3 / 1 |
| restart initial / multiplier / max delay | 500ms / 2 / 30s |
| restart jitter | ±20% |
| restart max attempts / reset after | 5 / 60s |
| graceful / force shutdown | 5s / 2s |
| app exit global deadline | 10s |
| concurrent starts | 8 |
| registered services limit | 1024 |
| dependency readiness timeout | 60s |
| retained log lines / audit entries per service | 500 / 200 |
| log batch interval / max lines | 0 (per-line) / 256 |
| log rotation threshold | 10 MB |
| log redaction | enabled |
| shared registry heartbeat | 5s |
| config file poll interval | 1s |
| control heartbeat / stale after | 5s / 30s |
| WebSocket reconnect min / max | 500ms / 30s |

`start`/`restart` wait for the **first attempt**; if it fails while an automatic
restart is scheduled, the command returns `restarting` and the supervisor keeps
retrying in the background. `stop`/`kill` wait for `stopped`.

Preflight failures never auto-restart in v1. `OnFailure` restarts start failures
and abnormal exits; `Always` also restarts clean exits; `OnUnhealthy` requires a
health probe. A service that runs stably for `resetAfter` resets its restart
budget.

## TypeScript bindings

The Rust types are exported to `guest-js/src/bindings` by `ts-rs`:

```sh
cargo test --lib export_bindings
```

`TS_RS_EXPORT_DIR` is configured in `.cargo/config.toml`. The generated files are
checked in; CI can run `git diff --exit-code guest-js/src/bindings` after tests
to detect drift.

## Development

```sh
cargo fmt --check
cargo clippy --all-features --all-targets -- -D warnings
cargo test --all-features
pnpm typecheck
pnpm build
```

Runnable examples:

```sh
# Full Tauri plugin integration (heartbeat task + status/log UI)
pnpm --dir examples/tauri-app install
pnpm --dir examples/tauri-app build
cargo run --manifest-path examples/tauri-app/src-tauri/Cargo.toml

# Process service: spawns itself in --child mode, streams logs, force-kills
cargo run --example process_service --features process

# In-process axum HTTP server with /health and /api
cargo run --example http_service --features http

# Hand-written Service + RunningService
cargo run --example custom_service
```

A real Tauri `externalBin` sidecar demo lives in `examples/sidecar-app`:

```sh
examples/sidecar-app/prepare-sidecar.ps1   # Windows
# examples/sidecar-app/prepare-sidecar.sh  # macOS/Linux
cargo run --manifest-path examples/sidecar-app/src-tauri/Cargo.toml
```

## Releasing

Rust releases use [release-plz](https://release-plz.dev) via
[`.github/workflows/release-plz.yml`](.github/workflows/release-plz.yml) and
[`release-plz.toml`](release-plz.toml). release-plz opens the version/changelog
PR, then publishes the crate and creates the `vX.Y.Z` tag after the PR merges.
The workflow also aligns `package.json` on the release PR, and a follow-up job
publishes npm only after verifying the release-plz tag, crates.io version, and
`package.json` all match. The first crate/package version uses
`CARGO_REGISTRY_TOKEN` / `NPM_TOKEN`; once the registry package exists, the same
workflow switches to OIDC trusted publishing. See
[docs/RELEASE.md](docs/RELEASE.md) for bootstrap, trusted-publisher, retry, and
alignment rules.

## 中文快速开始

1. 在 `Cargo.toml` 启用 feature：

   ```toml
   tauri-plugin-background = { version = "0.1", features = ["task"] }
   ```

2. 在 `lib.rs` 注册 `BackgroundBuilder`，用 `register_service` 或
   `register_factory` 注册服务。`tauri.conf.json` 的 `plugins.background` 里
   可以声明 `autoStart` 和策略；没有配置文件时使用默认值。
3. 在 capability 中加入 `"background:default"`。需要 `kill` / `stop_all` /
   `create` / `remove` / `reload` / `clear_logs` 时再单独添加对应权限。
4. 前端使用 `tauri-plugin-background` 的 `startService` / `stopService` /
   `getServiceLogs` / `onServiceStatus` 等类型化函数。

## License

MIT OR Apache-2.0.
