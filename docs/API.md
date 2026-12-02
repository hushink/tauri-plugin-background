# Rust and TypeScript API

The Tauri layer is a thin adapter over `ServiceManager`. Rust callers can use
the plugin handle or the manager directly; the frontend uses Tauri commands and
events. For a task-oriented walkthrough, see the [Usage guide](USAGE.md).

## Plugin setup

```rust
use tauri_plugin_background::BackgroundBuilder;

tauri::Builder::default()
    .plugin(
        BackgroundBuilder::<tauri::Wry>::new()
            .register_service(|app| build_service(app))
            .register_factory(|app| {
                Arc::new(ProcessFactory::new(app.clone()))
            })
            .build(),
    )
    .run(tauri::generate_context!())
    .expect("error while running tauri application");
```

- `register_service(FnOnce(&AppHandle<R>) -> ServiceSpec)` adds a code-defined
  service.
- `register_factory(FnOnce(&AppHandle<R>) -> Arc<dyn ServiceFactory>)` adds a
  `kind` usable from declarative config, `create`, and `reload`.

The plugin reads `BackgroundConfig` from `plugins.background`, registers the
built-in factories enabled by features, applies `services`, starts auto-start
services, and optionally starts the watched config file and control plane.

## Rust: `Background<R>`

Access it through `BackgroundExt`:

```rust
use tauri_plugin_background::BackgroundExt;

let background = app.background();
```

Lifecycle:

| Method | Returns |
|---|---|
| `start(&self, id)` | `Result<CommandResult<StartOutcome>, BackgroundError>` |
| `stop(&self, id)` | `Result<CommandResult<StopOutcome>, BackgroundError>` |
| `restart(&self, id)` | `Result<CommandResult<StartOutcome>, BackgroundError>` |
| `kill(&self, id)` | `Result<CommandResult<StopOutcome>, BackgroundError>` |
| `stop_all()` / `stop_many(ids)` | `Vec<StopAllResult>` |
| `create(id, kind, config)` | `Result<ServiceSnapshot, BackgroundError>` |
| `remove(&self, id)` | `Result<(), BackgroundError>` |
| `reload(id, spec)` / `reload_from_factory(id, kind, config)` | `Result<ServiceSnapshot, BackgroundError>` |
| `shutdown()` | stops the control server and all services |

Queries:

| Method | Notes |
|---|---|
| `list()` | all snapshots; uptime refreshed on read |
| `status(id)` | one snapshot |
| `readiness(id)` | readiness only; mirrors health without a readiness probe |
| `metrics(id)` | phase, health, PID, uptime, restarts, CPU/memory |
| `logs(id, limit)` / `logs_since(id, after, limit)` | newest N, or lines after an exclusive cursor |
| `history(id, limit)` | audit entries |
| `state(id)` / `states()` | enabled/disabled and desired state |
| `enable(id)` / `disable(id)` | persisted control state |
| `shared_services()` / `resolve_shared_service(name)` | cross-process discovery |
| `shared_registry_path()` | `Option<PathBuf>` when active |
| `control_endpoint()` / `control_server()` | `control` feature only |

Commands wait for the first start/stop attempt. If a failed start schedules a
restart, `start` returns `StartOutcome::Restarting` and retries happen in the
background. `remove` is limited to dynamic or config-managed services; static
registrations fail with `NOT_REMOVABLE`, and active dependents fail with
`BUSY`. Removing an active dynamic service stops it first.

## Typed services

A `ServiceKey<T>` binds an id and a type at compile time:

```rust
use std::sync::Arc;
use tauri_plugin_background::{BackgroundExt, ServiceKey};

static DOWNLOADER: ServiceKey<tonic::transport::Channel> =
    ServiceKey::new("downloader");

let channel: Arc<tonic::transport::Channel> =
    app.background().typed_service(&DOWNLOADER).await?;
```

Publishing side (inside `Service::start` or a task closure):

```rust
ctx.provide(&DOWNLOADER, Arc::new(channel))?;
// or, for runtime-configured adapters:
ctx.provide_service(Arc::new(client))?;
```

Lookup rules:

- The service must be in `running`; otherwise `NOT_READY`.
- `typed_service(&key)` requires the publisher to have used the matching id.
  A running service that published nothing returns `NOT_FOUND`.
- `typed_service_by_id::<T>(id)` resolves a value without a compile-time key,
  for services configured at runtime (gRPC/WebSocket clients).
- Values are removed on stop, failure, restart, or removal. A value from a
  superseded start is rejected at publish time.
- In Tauri commands, `TypedService<T>` resolves by type alone when exactly one
  running service publishes `T`; multiple publishers produce an ambiguity
  error. Prefer `ServiceKey` when more than one can publish the same type.

## Rust: `ServiceManager`

The core manager is Tauri-independent and available without the plugin layer:

```rust
use std::sync::Arc;
use tauri_plugin_background::{ManagerConfig, ServiceManager};

let manager = ServiceManager::new(Arc::new(sink), ManagerConfig::default());
manager.register(spec).await?;
manager.start("api").await?;
```

It exposes the same lifecycle/query methods as `Background`, plus
`register(spec)`, `factory(kind)`, and `typed_registry()`. Use it for tests,
headless binaries, or embedding without Tauri.

## Errors

Commands reject with a structured `BackgroundError`:

```json
{
  "code": "START_FAILED",
  "message": "failed to spawn process: ...",
  "serviceId": "ml-engine",
  "details": { "attempt": 1 }
}
```

`code` is stable and machine-readable. Notable codes: `DISABLED`, `NOT_READY`,
`BUSY`, `PERMISSION_DENIED`, `NOT_REMOVABLE`, `LIMIT_EXCEEDED`,
`DYNAMIC_CREATE_NOT_ALLOWED`, `PRECHECK_FAILED`, `START_TIMEOUT`,
`STOP_TIMEOUT`.

`StartOutcome`: `started`, `alreadyRunning`, `alreadyStarting`, `restarting`.
`StopOutcome`: `stopped`, `alreadyStopped`.

## Tauri commands

Invoked as `plugin:background|<command>`. Commands that target a managed
service accept the `{ "id": ... }` scope described in
[Configuration](CONFIGURATION.md#command-scopes); `shared_service` targets an
alias and is not scoped.

| Command | Permission | Purpose |
|---|---|---|
| `list` | `background:allow-list` | snapshots, filtered by scope |
| `status` | `background:allow-status` | one snapshot |
| `readiness` | `background:allow-readiness` | readiness status |
| `start` | `background:allow-start` | start |
| `stop` | `background:allow-stop` | graceful stop |
| `restart` | `background:allow-restart` | restart |
| `kill` | `background:allow-kill` | force stop |
| `stop_all` | `background:allow-stop-all` | stop every permitted service |
| `create` | `background:allow-create` | create from a dynamic factory |
| `remove` | `background:allow-remove` | unregister |
| `reload` | `background:allow-reload` | replace from a factory |
| `reload_config` | `background:allow-reload-config` | replace from full `ServiceConfig` |
| `logs` | `background:allow-logs` | `limit`, `after` |
| `clear_logs` | `background:allow-clear-logs` | clear ring |
| `metrics` | `background:allow-metrics` | runtime metrics |
| `history` | `background:allow-history` | audit entries |
| `clear_history` | `background:allow-clear-history` | clear audit |
| `enable` / `disable` | `background:allow-enable` / `background:allow-disable` | persisted control |
| `state` / `states` | `background:allow-state` / `background:allow-states` | control state |
| `shared_services` / `shared_service` | `background:allow-shared-services` / `background:allow-shared-service` | discovery |

`background:default` includes list, status, readiness, start, stop, restart,
logs, metrics, history, state, states, and the shared-service reads.

## TypeScript

```ts
import {
  startService,
  stopService,
  restartService,
  killService,
  getServiceStatus,
  getServiceReadiness,
  listServices,
  stopAllServices,
  createService,
  removeService,
  reloadService,
  reloadServiceConfig,
  getServiceLogs,
  clearServiceLogs,
  getServiceMetrics,
  getServiceHistory,
  clearServiceHistory,
  getServiceState,
  getServiceStates,
  enableService,
  disableService,
  getSharedServices,
  resolveSharedService
} from 'tauri-plugin-background'
```

All functions return promises and reject with `BackgroundError`. Types are
generated from Rust with `ts-rs` into `guest-js/src/bindings/` and re-exported
from the package root (`export type *`).

Event listeners return an `UnlistenFn`:

```ts
const unlisten = await onServiceReadiness(({ id, readiness }) => {
  console.log(id, readiness)
})
unlisten()
```

| Listener | Event |
|---|---|
| `onServiceStatus` | `background://status` |
| `onServiceHealth` | `background://health` |
| `onServiceReadiness` | `background://readiness` |
| `onServiceLog` | `background://log` |
| `onServiceLogBatch` | `background://log-batch` |
| `onServiceRestart` | `background://restart` |
| `onServiceExit` | `background://exit` |
| `onConfigReload` | `background://config` |

Payload shapes are exported as `StatusPayload`, `HealthPayload`,
`ReadinessPayload`, `LogEventPayload`, `LogBatchPayload`, `RestartPayload`,
`ExitPayload`, and `ConfigReloadPayload`. See [Operations](OPERATIONS.md) for
when each fires.

### Log cursors

`getServiceLogs(id, limit, after)` returns oldest-first. Use the last returned
`timestamp` as the next `after`; timestamps are strictly increasing per service,
so no same-millisecond line is skipped. Without `after`, `limit` selects the
newest N lines.

### Batch events

When `logBatchMs > 0`, subscribe to `onServiceLogBatch` instead of
`onServiceLog`. Each batch is flushed by time, by `logBatchMax` lines, or on
shutdown; `dropped` reports lines the bounded event channel could not deliver.
Retained logs remain available through `getServiceLogs`.

## Bindings

TypeScript types are generated during `cargo test`:

```sh
cargo test --all-features
pnpm typecheck
pnpm build
```

Rust types opt in with `#[cfg_attr(test, derive(ts_rs::TS))]` and export under
`guest-js/src/bindings/`. Public enums are `#[non_exhaustive]`, so downstream
matches need a wildcard arm; this leaves room for new variants without a
breaking release.
