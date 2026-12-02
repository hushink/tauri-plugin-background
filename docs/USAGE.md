# Usage Guide

This is a task-oriented walkthrough. It starts with one in-process service and
grows into sidecar processes, dependency ordering, typed handles, frontend
observability, hot reload, and cross-process discovery.

Reference material:

- [Configuration](CONFIGURATION.md) — every option and default
- [Adapters](ADAPTERS.md) — process, task, HTTP, observe, gRPC, WebSocket
- [Operations](OPERATIONS.md) — logs, metrics, registry, control plane
- [API](API.md) — Rust/TypeScript surface and permissions

Contents:

- [1. Dependencies and feature flags](#1-dependencies-and-feature-flags)
- [2. A minimal task service](#2-a-minimal-task-service)
- [3. Frontend panel](#3-frontend-panel)
- [4. Sidecar processes, health, and dependencies](#4-sidecar-processes-health-and-dependencies)
- [5. Reading logs, readiness, metrics, and history](#5-reading-logs-readiness-metrics-and-history)
- [6. Code-first process service](#6-code-first-process-service)
- [7. Custom service with a typed handle](#7-custom-service-with-a-typed-handle)
- [8. Hot-reloaded services from a JSON file](#8-hot-reloaded-services-from-a-json-file)
- [9. Cross-process discovery and control](#9-cross-process-discovery-and-control)
- [10. Testing your services](#10-testing-your-services)
- [11. Production checklist](#11-production-checklist)

## What you will build

A Tauri app with:

- `heartbeat`: an in-process task that logs once per second.
- `database`: a sidecar process with a TCP health check.
- `ml-engine`: a sidecar process that depends on `database`, becomes ready only
  after its HTTP health endpoint returns 200, and restarts on failure.
- A React panel that lists services, readiness, and recent logs.

Later sections add a config-file hot reload, a custom `Service` with a typed
handle, and a small cross-process client.

### Project layout

```text
my-app/
├─ package.json
├─ src/
│  └─ BackgroundPanel.tsx
└─ src-tauri/
   ├─ Cargo.toml
   ├─ tauri.conf.json
   ├─ capabilities/
   │  └─ default.json
   ├─ binaries/
   │  ├─ database-x86_64-pc-windows-msvc.exe
   │  └─ ml-engine-x86_64-pc-windows-msvc.exe
   └─ src/
      └─ lib.rs
```

The `-<target-triple>` suffix is required for Tauri `externalBin` sidecars. The
suffix differs per platform, for example `aarch64-apple-darwin` or
`x86_64-unknown-linux-gnu`.

## 1. Dependencies and feature flags

Minimal `src-tauri/Cargo.toml` additions:

```toml
[dependencies]
tauri = { version = "2", features = [] }
tauri-plugin-background = { version = "0.1", features = ["task", "process", "http-probe"] }
tokio = { version = "1", features = ["time", "sync", "macros"] }
serde_json = "1" # only needed for the share metadata example
```

Why these features:

| Feature | Used by |
|---|---|
| `task` | `heartbeat` |
| `process` | `database`, `ml-engine` |
| `http-probe` | `ml-engine` HTTP health probe |
| `metrics` | optional CPU/memory metrics |
| `tracing` | optional structured lifecycle events |

Enable `observe`, `grpc-client`, `websocket-client`, or `control` only when you
need those adapters. Features are additive and `default = []`.

## 2. A minimal task service

Create `src-tauri/src/lib.rs`:

```rust
use std::time::Duration;

use tauri_plugin_background::{
    BackgroundBuilder, LogStream, ServiceEvent, ServiceMeta, ServiceSpec, TaskServiceBuilder,
};

fn heartbeat_spec() -> ServiceSpec {
    let meta = ServiceMeta::new("heartbeat", "Heartbeat", "task");

    TaskServiceBuilder::new(meta)
        .auto_start(true)
        .task(|ctx| async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(1));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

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
        .expect("heartbeat task config")
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(
            BackgroundBuilder::<tauri::Wry>::new()
                .register_service(|_app| heartbeat_spec())
                .build(),
        )
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
```

Important details:

- `ctx.cancel.cancelled()` is the cooperative shutdown signal. `TaskServiceBuilder`
  cancels it on both graceful and force stop; force stop also aborts the task.
- `ServiceEvent::Log` is recorded before being forwarded to the UI. `timestamp: 0`
  is replaced by a strictly increasing timestamp, so live events and query
  results agree.
- `register_service` runs during plugin setup, so it can capture an `AppHandle`
  when a path or app state is needed.

### Permissions

`src-tauri/capabilities/default.json`:

```json
{
  "$schema": "../gen/schemas/desktop-schema.json",
  "identifier": "default",
  "description": "Default capability",
  "windows": ["main"],
  "permissions": ["core:default", "background:default"]
}
```

`background:default` already allows `list`, `status`, `readiness`, `start`,
`stop`, `restart`, `logs`, `metrics`, `history`, `state`, `states`, and the
shared-service reads. Add destructive permissions explicitly:

```json
{
  "permissions": [
    "background:default",
    "background:allow-kill",
    "background:allow-stop-all",
    "background:allow-clear-logs"
  ]
}
```

### Run it

```sh
pnpm tauri dev
```

The `heartbeat` service starts automatically. From the frontend, call
`listServices()` and subscribe to `onServiceLog` to see one line per second.

## 3. Frontend panel

Install the bindings package:

```sh
pnpm add tauri-plugin-background
```

A framework-agnostic starter:

```ts
import {
  getServiceLogs,
  listServices,
  onServiceLog,
  onServiceReadiness,
  onServiceStatus,
  startService,
  stopService
} from 'tauri-plugin-background'

export async function watchBackground() {
  const initial = await listServices()
  console.log('services', initial)

  const unlisteners = [
    await onServiceStatus(({ snapshot }) => {
      console.log(snapshot.id, snapshot.phase, snapshot.health)
    }),
    await onServiceLog((payload) => {
      if ('line' in payload) {
        console.log(`[${payload.id}] ${payload.line}`)
      }
    }),
    await onServiceReadiness(({ id, readiness }) => {
      console.log(id, 'readiness:', readiness)
    })
  ]

  // Call this when the component/window is destroyed.
  return () => unlisteners.forEach((unlisten) => unlisten())
}
```

A complete React component with initial loading, live updates, and controls:

```tsx
import { useEffect, useState } from 'react'
import {
  listServices,
  onServiceLog,
  onServiceReadiness,
  onServiceStatus,
  startService,
  stopService,
  type ServiceLog,
  type ServiceSnapshot
} from 'tauri-plugin-background'

export function BackgroundPanel() {
  const [services, setServices] = useState<ServiceSnapshot[]>([])
  const [lines, setLines] = useState<ServiceLog[]>([])
  const [readiness, setReadiness] = useState<Record<string, string>>({})

  useEffect(() => {
    let disposed = false
    const unlisteners: Array<() => void> = []

    void (async () => {
      const initial = await listServices()
      if (disposed) return
      setServices(initial)

      const status = await onServiceStatus(({ snapshot }) => {
        setServices((current) => {
          const next = current.filter((item) => item.id !== snapshot.id)
          next.push(snapshot)
          return next.sort((a, b) => a.id.localeCompare(b.id))
        })
      })
      if (disposed) {
        status()
        return
      }
      unlisteners.push(status)

      const log = await onServiceLog((payload) => {
        if ('line' in payload) {
          setLines((current) => [...current, payload].slice(-200))
        }
      })
      if (disposed) {
        log()
        return
      }
      unlisteners.push(log)

      const ready = await onServiceReadiness(({ id, readiness }) => {
        setReadiness((current) => ({ ...current, [id]: readiness }))
      })
      if (disposed) {
        ready()
        return
      }
      unlisteners.push(ready)
    })()

    return () => {
      disposed = true
      unlisteners.forEach((unlisten) => unlisten())
    }
  }, [])

  return (
    <main>
      <h1>Background services</h1>
      <ul>
        {services.map((service) => (
          <li key={service.id}>
            <strong>{service.id}</strong> {service.phase} / {service.health} /
            ready={readiness[service.id] ?? 'unknown'}{' '}
            <button onClick={() => void startService(service.id)}>start</button>
            <button onClick={() => void stopService(service.id)}>stop</button>
          </li>
        ))}
      </ul>
      <pre>{lines.map((line) => `[${line.id}] ${line.line}`).join('\n')}</pre>
    </main>
  )
}
```

Events are best-effort. For a complete log view, pair the event stream with a
cursor query:

```ts
let cursor = 0

export async function refreshLogs() {
  const page = await getServiceLogs('ml-engine', 100, cursor)
  if (page.length > 0) {
    cursor = page[page.length - 1].timestamp
  }
  return page
}
```

`cursor` is exclusive and timestamps are strictly increasing per service. Do not
use `Date.now()` as the cursor.

## 4. Sidecar processes, health, and dependencies

Declare the sidecars in `tauri.conf.json`:

```jsonc
{
  "bundle": {
    "externalBin": ["binaries/database", "binaries/ml-engine"]
  },
  "plugins": {
    "background": {
      "logDir": "background-logs",
      "logMaxFileBytes": 10000000,
      "services": [
        {
          "id": "database",
          "kind": "process",
          "name": "Database",
          "autoStart": true,
          "config": {
            "program": "binaries/database",
            "sidecar": true,
            "args": ["--port", "5432"],
            "captureLogs": true,
            "killTree": true
          },
          "health": {
            "probe": { "type": "tcp", "host": "127.0.0.1", "port": 5432 },
            "startupTimeoutMs": 30000,
            "startupIntervalMs": 500,
            "intervalMs": 5000,
            "failureThreshold": 3
          },
          "restart": {
            "policy": "onFailure",
            "maxAttempts": 5
          }
        },
        {
          "id": "ml-engine",
          "kind": "process",
          "name": "ML Engine",
          "autoStart": true,
          "dependsOn": ["database"],
          "healthyDependencies": ["database"],
          "restartDependents": true,
          "config": {
            "program": "binaries/ml-engine",
            "sidecar": true,
            "args": ["--port", "9527", "--database", "127.0.0.1:5432"],
            "env": { "MODEL_PATH": "models/model.onnx" },
            "captureLogs": true,
            "killTree": true
          },
          "health": {
            "probe": {
              "type": "http",
              "url": "http://127.0.0.1:9527/health",
              "expectedStatus": 200,
              "timeoutMs": 2000
            },
            "startupProbe": {
              "type": "tcp",
              "host": "127.0.0.1",
              "port": 9527
            },
            "startupTimeoutMs": 60000,
            "startupIntervalMs": 500,
            "intervalMs": 10000,
            "failureThreshold": 3,
            "successThreshold": 1
          },
          "restart": {
            "policy": "onFailure",
            "initialDelayMs": 500,
            "multiplier": 2,
            "maxDelayMs": 30000,
            "jitter": 0.2,
            "maxAttempts": 5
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

What happens:

1. `database` starts first and must pass its TCP startup check and report
   `healthy` before `ml-engine` is considered.
2. `ml-engine` starts only after `database` is healthy because it lists
   `healthyDependencies`.
3. `ml-engine` leaves `starting` only after its own startup probe succeeds.
   Its HTTP liveness probe then runs every 10 seconds.
4. Stopping `database` first stops `ml-engine`; the reverse dependency is
   enforced.
5. If `database` restarts, `ml-engine` is restarted too (`restartDependents`).

`healthyDependencies` has two requirements: the id must also appear in
`dependsOn`, and the dependency must have a health probe. Both are validated
when the service is built.

### Sidecar resolution

With `"sidecar": true`, `program` is resolved through Tauri's external-binary
path. Do not include the target triple in `program`; Tauri adds it when
bundling. The `externalBin` entry is the same path without the suffix.

On Windows, `killTree` also terminates descendants. `captureLogs` sends
stdout/stderr lines to the log ring and the `background://log` event.

## 5. Reading logs, readiness, metrics, and history

```ts
import {
  getServiceHistory,
  getServiceLogs,
  getServiceMetrics,
  getServiceReadiness
} from 'tauri-plugin-background'

const logs = await getServiceLogs('ml-engine', 100)
const readiness = await getServiceReadiness('ml-engine')
const metrics = await getServiceMetrics('ml-engine')
const audit = await getServiceHistory('ml-engine', 20)

console.log({
  logs,
  readiness,
  phase: metrics.phase,
  pid: metrics.pid,
  uptime: metrics.uptimeMs,
  restarts: metrics.restartCount,
  audit
})
```

- `readiness` is separate from `health` when a `readinessProbe` is configured.
  Without one, it mirrors liveness.
- `metrics.cpuPercent` and `memoryBytes` are populated by the process adapter
  when the `metrics` feature is enabled.
- Audit history contains status/health/restart/exit entries, not log lines.

## 6. Code-first process service

Use `ProcessServiceBuilder` when the program path is computed at runtime, or
when you want to share configuration with other Rust code:

```rust
use std::path::PathBuf;

use tauri::Manager;
use tauri_plugin_background::{
    BackgroundBuilder, ProcessServiceBuilder, RestartPolicy, ServiceMeta, ServiceSpec,
};

fn worker_spec(program: PathBuf, model: PathBuf) -> ServiceSpec {
    ProcessServiceBuilder::new(
        ServiceMeta::new("worker", "Worker", "process"),
        program,
    )
    .arg("--model")
    .arg(model.to_string_lossy().into_owned())
    .env("RUST_LOG", "info")
    .cwd(".")
    .capture_logs(true)
    .hidden(true)
    .kill_tree(true)
    .auto_start(true)
    .build()
    .with_restart(RestartPolicy::OnFailure)
    .with_max_attempts(5)
}

pub fn register_worker(builder: BackgroundBuilder<tauri::Wry>) -> BackgroundBuilder<tauri::Wry> {
    builder.register_service(|app| {
        let program = app
            .path()
            .resolve_external_bin("binaries/worker")
            .expect("worker sidecar is bundled");
        let model = app
            .path()
            .resource_dir()
            .expect("resource directory")
            .join("models/model.onnx");
        worker_spec(program, model)
    })
}
```

`ProcessServiceBuilder` always treats `program` as a concrete path; it does not
apply `sidecar` resolution. Resolving with `resolve_external_bin` gives you the
same behavior as the declarative `"sidecar": true` form.

Health and startup probes for a process are usually clearer in declarative
config. If you need them in code, use `HealthSpec`:

```rust
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tauri_plugin_background::{health_probe_fn, HealthReport, HealthSpec};

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

let probe = health_probe_fn("worker-liveness", |_ctx| async move {
    // Replace with a real check.
    HealthReport::healthy(now_ms())
});

let mut health = HealthSpec::new(Arc::new(probe));
health.policy.failure_threshold = 3;
health.timing.interval = Duration::from_secs(10);
health.timing.timeout = Duration::from_secs(2);

let spec = worker_spec(program, model).with_health(health);
```

Use `with_startup_probe` and `with_readiness_probe` on `HealthSpec` when the
startup and readiness checks differ from liveness.

## 7. Custom service with a typed handle

Use a custom `Service` when the backend is neither a child process nor a simple
task. This example publishes an `Arc<ModelClient>` so Tauri commands can call it
without stringly typed IPC or sending client state through JavaScript.

Add the dependencies:

```toml
async-trait = "0.1"
tokio-util = { version = "0.7", features = ["rt"] }
```

`src-tauri/src/model.rs`:

```rust
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tauri_plugin_background::{
    BackgroundError, ExitReason, LogStream, RunningService, Service, ServiceContext,
    ServiceEvent, ServiceExit, ServiceKey, ServiceMeta, StopMode,
};
use tokio_util::sync::CancellationToken;

pub struct ModelClient {
    endpoint: String,
}

impl ModelClient {
    pub async fn predict(&self, prompt: &str) -> Result<Vec<f32>, BackgroundError> {
        // Replace with a real HTTP/gRPC call to `self.endpoint`.
        let _ = (&self.endpoint, prompt);
        Ok(vec![0.0; 4])
    }
}

pub static MODEL: ServiceKey<ModelClient> = ServiceKey::new("model-service");

pub struct ModelService {
    meta: ServiceMeta,
    endpoint: String,
}

impl ModelService {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            meta: ServiceMeta::new("model-service", "Model Service", "model"),
            endpoint: endpoint.into(),
        }
    }
}

#[async_trait]
impl Service for ModelService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        let client = Arc::new(ModelClient {
            endpoint: self.endpoint.clone(),
        });
        ctx.provide(&MODEL, client)?;

        let cancel = CancellationToken::new();
        let worker_cancel = cancel.clone();
        let events = ctx.events.clone();
        let id = ctx.id.clone();
        let join = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(30));
            loop {
                tokio::select! {
                    _ = worker_cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        events.emit(ServiceEvent::Log {
                            id: id.clone(),
                            stream: LogStream::Stdout,
                            line: "model keepalive".into(),
                            timestamp: 0,
                        });
                    }
                }
            }
        });

        Ok(Box::new(ModelRunning { cancel, join }))
    }
}

struct ModelRunning {
    cancel: CancellationToken,
    join: tokio::task::JoinHandle<()>,
}

#[async_trait]
impl RunningService for ModelRunning {
    async fn stop(&mut self, mode: StopMode) -> Result<(), BackgroundError> {
        self.cancel.cancel();
        match mode {
            StopMode::Graceful => {
                let _ = (&mut self.join).await;
            }
            StopMode::Force => {
                self.join.abort();
                let _ = (&mut self.join).await;
            }
        }
        Ok(())
    }

    async fn wait(&mut self) -> ServiceExit {
        let result = (&mut self.join).await;
        ServiceExit {
            code: None,
            signal: None,
            // Map a panic/abort to ExitReason::Failed in production code.
            reason: if result.is_ok() {
                ExitReason::Completed
            } else {
                ExitReason::Failed
            },
            at: now_ms(),
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
```

Register it with the plugin:

```rust
use std::sync::Arc;

use tauri_plugin_background::{BackgroundBuilder, ServiceSpec};

mod model;

fn background_plugin() -> tauri::plugin::TauriPlugin<tauri::Wry, Option<tauri_plugin_background::BackgroundConfig>> {
    BackgroundBuilder::<tauri::Wry>::new()
        .register_service(|_app| {
            ServiceSpec::new(Arc::new(model::ModelService::new(
                "http://127.0.0.1:9527",
            )))
            .with_auto_start(true)
        })
        .build()
}
```

Expose a command that resolves the handle:

```rust
use tauri::State;
use tauri_plugin_background::Background;

use crate::model::MODEL;

#[tauri::command]
async fn predict(
    background: State<'_, Background<tauri::Wry>>,
    prompt: String,
) -> Result<Vec<f32>, String> {
    let client = background
        .typed_service(&MODEL)
        .await
        .map_err(|error| error.to_string())?;

    client
        .predict(&prompt)
        .await
        .map_err(|error| error.to_string())
}

pub fn run() {
    tauri::Builder::default()
        .plugin(background_plugin())
        .invoke_handler(tauri::generate_handler![predict])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
```

And call it from TypeScript:

```ts
import { invoke } from '@tauri-apps/api/core'

const prediction = await invoke<number[]>('predict', { prompt: 'hello' })
```

Rules for typed handles:

- `ServiceKey::new("model-service")` must match `ServiceMeta`'s id exactly.
- The service must be `running`; otherwise lookup fails with `NOT_READY`.
- The value is removed on stop, failure, restart, or removal. A superseded
  start attempt cannot publish into the current generation.
- If the service is running but never called `provide`, lookup fails with
  `NOT_FOUND`.

## 8. Hot-reloaded services from a JSON file

Keep code-defined services in Rust, and let a watched file manage the services
that differ per deployment.

`tauri.conf.json`:

```jsonc
{
  "plugins": {
    "background": {
      "configFile": "background-services.json",
      "configWatchIntervalMs": 1000
    }
  }
}
```

`background-services.json` contains only the service set:

```jsonc
{
  "services": [
    {
      "id": "worker",
      "kind": "process",
      "name": "Worker",
      "autoStart": true,
      "config": {
        "program": "binaries/worker",
        "sidecar": true,
        "args": ["--mode", "batch"]
      },
      "restart": { "policy": "onFailure" }
    }
  ]
}
```

A relative `configFile` resolves under the app config directory, not next to
`tauri.conf.json`. During development, either use an absolute path in
`tauri.conf.json` or place the file in the platform app-config directory.
A malformed file found during initial setup fails plugin startup. Once the app
is running, each watch attempt emits `background://config` with `ok` and an
optional `error`.

Apply behavior:

- The file is parsed, validated, and diffed as a whole. A malformed file does
  not partially apply.
- Added services are registered; removed services are stopped and discarded.
- Changed services are replaced. A service the user explicitly stopped stays
  stopped even if its new definition has `autoStart: true`.
- Active dependents are stopped and restarted with their dependency.
- Each attempt emits `background://config` with `{ path, ok, error?, at }`.

```ts
import { onConfigReload } from 'tauri-plugin-background'

const unlisten = await onConfigReload(({ path, ok, error }) => {
  if (ok) {
    console.log('applied', path)
  } else {
    console.error('config rejected', path, error)
  }
})
```

Static services registered with `register_service` are not managed by the file
and cannot be removed by it. Config-file services are marked managed and can be
reconciled.

## 9. Cross-process discovery and control

### Publish an endpoint

```rust
use tauri_plugin_background::{ProcessServiceBuilder, ServiceMeta, ShareConfig};

fn model_spec() -> tauri_plugin_background::ServiceSpec {
    ProcessServiceBuilder::new(
        ServiceMeta::new("model-service", "Model Service", "process"),
        "binaries/model-server",
    )
    .build()
    .with_share(ShareConfig {
        name: Some("model".into()),
        protocol: "http".into(),
        endpoint: "http://127.0.0.1:9527".into(),
        metadata: Some(serde_json::json!({ "model": "local" })),
    })
}
```

The same contract can be declared in a service definition:

```jsonc
"share": {
  "name": "model",
  "protocol": "http",
  "endpoint": "http://127.0.0.1:9527",
  "metadata": { "model": "local" }
}
```

A child process started by the process adapter receives the registry path in
`BACKGROUND_SERVICE_REGISTRY`. External processes can be given the same path
explicitly.

### Consume from another process

```rust
use std::time::{SystemTime, UNIX_EPOCH};
use tauri_plugin_background::read_shared_registry;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::var("BACKGROUND_SERVICE_REGISTRY")?;
    let snapshot = read_shared_registry(&path)?;

    if snapshot.is_stale(now_ms(), 15_000) {
        eprintln!("registry owner has stopped refreshing");
    }

    if let Some(model) = snapshot.services.get("model") {
        println!(
            "{} {} phase={:?} health={:?}",
            model.protocol, model.endpoint, model.phase, model.health
        );
    }

    Ok(())
}
```

Use `resolve_shared_service(&path, "model")` when you only need one alias.

### Control the running app

With the `control` feature and a `control` block in `tauri.conf.json`:

```jsonc
"control": {
  "enabled": true,
  "bind": "127.0.0.1:0"
}
```

```rust
use tauri_plugin_background::ControlClient;

let registry = std::path::Path::new("..."); // registry path
let client = ControlClient::discover(registry)?;
let services = client.list().await?;
client.restart("ml-engine").await?;
```

The discovery file is written next to the registry and contains a per-run token
with owner-only permissions on Unix. Do not log or commit it. The server binds
loopback only; non-loopback addresses are rejected.

## 10. Testing your services

The core manager runs without Tauri, so service definitions can be tested
directly:

```rust
use std::sync::{Arc, Mutex};

use tauri_plugin_background::{
    EventSink, ManagerConfig, ServiceEvent, ServiceManager, ServicePhase, StartOutcome,
};

#[derive(Default)]
struct RecordingSink {
    events: Mutex<Vec<ServiceEvent>>,
}

impl EventSink for RecordingSink {
    fn emit(&self, event: ServiceEvent) {
        self.events.lock().unwrap().push(event);
    }
}

#[tokio::test]
async fn heartbeat_starts_and_stops() {
    let manager = ServiceManager::new(
        Arc::new(RecordingSink::default()),
        ManagerConfig::default(),
    );

    manager.register(heartbeat_spec()).await.unwrap();
    let started = manager.start("heartbeat").await.unwrap();
    assert_eq!(started.outcome, StartOutcome::Started);
    assert_eq!(
        manager.status("heartbeat").await.unwrap().phase,
        ServicePhase::Running
    );

    manager.stop("heartbeat").await.unwrap();
    assert_eq!(
        manager.status("heartbeat").await.unwrap().phase,
        ServicePhase::Stopped
    );
}
```

Place the test in a module that can see `heartbeat_spec` (for example
`#[cfg(test)] mod tests` in the same file), or move the spec into a reusable
`pub(crate)` module.

For time-sensitive services, keep the test service deterministic and use
`tokio::time::pause()` where possible. Avoid mocking the unit under test;
exercise the same `Service` implementation the app registers.

## 11. Production checklist

- [ ] Enable only the features you use; keep `default = []`.
- [ ] Grant `background:default` plus explicit permissions for destructive
      operations; use per-service ACL scopes when the frontend should only see
      one service.
- [ ] Bundle sidecars with `bundle.externalBin` and verify target-triple names.
- [ ] Set `logDir`, `logMaxFileBytes`, and `logRedaction.patterns` for secrets
      that are not caught by the built-in assignment rules.
- [ ] Use `healthyDependencies` only for dependencies with a real health probe.
- [ ] Set restart `maxAttempts` and a `resetAfterMs` budget; do not use `always`
      for a service that fails on invalid configuration.
- [ ] Set graceful and force shutdown budgets appropriate for each backend.
- [ ] For the control plane, keep `bind` loopback and protect the discovery
      file; it contains a bearer token.
- [ ] Prefer typed handles (`ServiceKey`) for in-process clients; use
      `typed_service_by_id` only for runtime-configured adapters.
- [ ] Run `cargo test --all-features` and the frontend typecheck before
      shipping.

## Common problems

| Symptom | Likely cause |
|---|---|
| `UNKNOWN_KIND` | The feature or custom factory for that `kind` is not registered. |
| `NOT_READY` from a typed lookup | The service is not running, or the start attempt was superseded. |
| `healthyDependencies` rejected | The id is missing from `dependsOn`, or the dependency has no health probe. |
| Sidecar not found | `externalBin` is missing, or the file lacks the target-triple suffix. |
| Config file never applies | A relative `configFile` resolves under the app config directory; check the `background://config` event. |
| Readiness always equals health | No `readinessProbe` is configured; readiness falls back to liveness. |
| Log cursor skips lines | `after` is being set to `Date.now()`; use the last returned `timestamp`. |
| No log files on disk | `logDir` is unset, or the bounded writer queue is dropping lines under load. |
| `BUSY` on reload/remove | Active dependents, or the service is starting/stopping. |
| Start fails with `DISABLED` | The service was disabled; call `enable` first. |

See [Configuration](CONFIGURATION.md), [Adapters](ADAPTERS.md),
[Operations](OPERATIONS.md), and [API](API.md) for the complete reference.
