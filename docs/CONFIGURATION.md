# Configuration

Plugin configuration lives under `plugins.background` in `tauri.conf.json`.

```jsonc
{
  "plugins": {
    "background": {
      "maxConcurrentStarts": 8,
      "maxServices": 1024,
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
      "control": {
        "enabled": true,
        "bind": "127.0.0.1:0",
        "staleAfterMs": 30000,
        "heartbeatMs": 5000
      },
      "logRedaction": {
        "enabled": true,
        "patterns": ["known-literal-secret"]
      },
      "services": []
    }
  }
}
```

Unknown fields in the root configuration and in `logRedaction` are rejected at
startup. This prevents a misspelled security setting from silently keeping a
default.

Relative `logDir`, `stateFile`, and `configFile` paths resolve under Tauri's
app log/config directories. `sharedRegistryPath` resolves under app data.

## Service definitions

```jsonc
{
  "id": "ml-engine",
  "kind": "process",
  "name": "ML Engine",
  "description": "Local model server",
  "tags": ["ml"],
  "autoStart": true,
  "dependsOn": ["database"],
  "healthyDependencies": ["database"],
  "restartDependents": true,
  "share": {
    "name": "ml-engine",
    "protocol": "http",
    "endpoint": "http://127.0.0.1:9527"
  },
  "config": {},
  "preflight": {},
  "health": {},
  "restart": {},
  "shutdown": {}
}
```

`config` is passed to the registered factory for the `kind`. Built-in kinds are
`process`, `http-observe`, `grpc-client`, and `websocket-client`; task and HTTP
services are usually code-defined. See [Adapters](ADAPTERS.md).

## Dependencies

- `dependsOn` is a DAG. Starting a service recursively starts dependencies
  first and waits for them to become ready.
- Stopping or killing a service stops active dependents first, recursively.
- `healthyDependencies` additionally waits for `health == healthy`. Every entry
  must also appear in `dependsOn`, and the dependency must have a health probe.
- `restartDependents` (default `true`) restarts active dependents when a
  dependency is restarted or recovers from a crash.
- Config validation rejects unknown dependencies and cycles. Code-defined specs
  are guarded at runtime.

A dependency that is already restarting is awaited up to
`ManagerConfig::dependency_timeout` (60s default).

## Preflight

Each start runs preflight checks before the backend starts.

```jsonc
"preflight": {
  "timeoutMs": 15000,
  "checkTimeoutMs": 5000,
  "checks": [
    { "type": "fileExists", "path": "binaries/ml-engine" },
    { "type": "dirExists", "path": "models" },
    { "type": "env", "name": "MODEL_PATH", "value": "models/model.onnx" },
    { "type": "portFree", "host": "127.0.0.1", "port": 9527 },
    { "type": "commandAvailable", "program": "python" }
  ]
}
```

Preflight failures fail the start and never auto-restart in v1.

## Health probes

```jsonc
"health": {
  "probe": { "type": "http", "url": "http://127.0.0.1:9527/health", "expectedStatus": 200 },
  "startupProbe": { "type": "tcp", "host": "127.0.0.1", "port": 9527 },
  "readinessProbe": { "type": "http", "url": "http://127.0.0.1:9527/ready" },
  "startupTimeoutMs": 30000,
  "startupIntervalMs": 1000,
  "intervalMs": 10000,
  "timeoutMs": 3000,
  "failureThreshold": 3,
  "successThreshold": 1
}
```

Probe types: `processAlive`, `tcp`, `http`, `grpc`, `none`. `http` requires the
`http-probe` feature and `grpc` requires `grpc-probe`. The gRPC probe calls the
standard `grpc.health.v1.Health/Check` service:

```jsonc
"probe": {
  "type": "grpc",
  "url": "http://127.0.0.1:50051",
  "service": "inference.Model",
  "timeoutMs": 2000
}
```

The three concerns are separable:

- **startup** (`startupProbe`, defaults to `probe`) gates the transition out of
  `starting`.
- **readiness** (`readinessProbe`) gates `healthyDependencies`. Without it,
  readiness follows liveness.
- **liveness** (`probe`) periodically determines `health` and can trigger
  `onUnhealthy` restarts.

Readiness only controls dependent starts; it never restarts the service. Observe
it with `background://readiness`, `getServiceReadiness(id)`, or
`Background::readiness(id)`.

`startupProbe` or `readinessProbe` without a base `probe` is rejected; a probe
set to `"type": "none"` cannot be used as an extra probe.

## Restart and shutdown

```jsonc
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
```

Policies: `never`, `onFailure`, `always`, `onUnhealthy`. `onUnhealthy` requires
a liveness probe. A service that stays up for `resetAfterMs` resets its restart
budget. Preflight failures are not retried.

`start`/`restart` wait for the first attempt. If it fails while a restart is
scheduled, the command returns `restarting` and the supervisor retries in the
background. `stop`/`kill` wait for `stopped`.

## Enable / disable and desired state

`disable` stops a service, persists the flag, and makes `start`/`restart` fail
with `DISABLED`. `enable` clears the flag and the `stopped` intent recorded by
`disable`, so `autoStart` applies again; it does not start the service.

`stateFile` persists both the disabled set and each service's desired lifecycle
state. Explicit `start`/`restart` records `running`; explicit `stop`/`kill`
records `stopped`; graceful app shutdown preserves the intent. On startup:

- services recorded as `running` start even if `autoStart` is `false`,
- services recorded as `stopped` stay stopped even if `autoStart` is `true`,
- otherwise the spec's `autoStart` applies.

An explicit stop is durable across app restarts and config-file applies.
`remove` clears the stored state.

## Hot reload

`reload` replaces one service definition. A running service is stopped, the old
actor is discarded, the new spec is registered, and the service starts again; a
stopped or failed service stays stopped. Reload is rejected while the service is
starting/stopping or has active dependents. There is no rollback for a single
reload.

`configFile` is polled at `configWatchIntervalMs`. Changes are diffed and
applied atomically after all new specs build:

- added services are registered (auto-start is honored),
- changed services are replaced; a user-stopped service stays stopped even if
  the new spec has `autoStart: true`,
- removed services are discarded,
- active dependents are stopped and restarted with their dependency.

If apply fails, previous specs, active services, and disabled/desired state are
restored. Each apply emits `background://config`.

## Command scopes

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

An empty scope is unrestricted. `list`, `states`, and `stop_all` are filtered by
the same scope.

## Defaults

| Setting | Default |
|---|---|
| max concurrent starts | 8 |
| registered services limit | 1024 |
| app exit global deadline | 10s |
| retained log lines / audit entries per service | 500 / 200 |
| log batch interval / max lines | 0 (per-line) / 256 |
| log rotation threshold | 10 MB |
| log redaction | enabled |
| config file poll interval | 1s |
| shared registry heartbeat | 5s |
| control heartbeat / stale after | 5s / 30s |
| preflight per-check / total | 5s / 15s |
| backend start timeout | 15s |
| startup probe timeout | 30s |
| health interval / timeout | 10s / 3s |
| health failure / success threshold | 3 / 1 |
| restart initial / multiplier / max delay | 500ms / 2 / 30s |
| restart jitter | ±20% |
| restart max attempts / reset after | 5 / 60s |
| graceful / force shutdown | 5s / 2s |
| dependency readiness timeout | 60s |
| WebSocket reconnect min / max | 500ms / 30s |
