# Operations

This page covers what the plugin keeps for observability and how multiple
processes share service information.

## Logs

Each service has a bounded in-memory log ring (`logCapacity`, default 500
lines). Lines are retrieved with `logs(id, limit)` or incrementally with
`logs_since(id, after, limit)` using the returned timestamp as the exclusive
cursor.

Timestamps are strictly increasing per service. If two lines share a
millisecond, or the wall clock moves backwards, the stored timestamp advances by
one millisecond so the `after` cursor never silently drops a line. This is why
callers should use the timestamp from the response, not their own clock.

Optional disk persistence:

```jsonc
{
  "logDir": "background-logs",
  "logMaxFileBytes": 10000000
}
```

- One append-only JSON-lines file per service: `<id>.log`.
- When a file would exceed `logMaxFileBytes`, it is rotated to `<id>.1.log`
  (the previous backup is replaced). `0` disables rotation.
- Sanitized ids keep a stable hash suffix (`svc_evil-<hash>.log`) so two
  distinct ids that sanitize to the same filename cannot collide.
- File writing is best-effort on a dedicated thread with a bounded queue. A
  full queue loses the disk copy, never the in-memory line.
- With no `logDir`, logs are memory-only.

### Redaction

Redaction is on by default and applies before storage and before any event is
emitted.

- Common credential assignments (`password`, `secret`, `token`, `api_key`,
  `authorization`, …) are replaced with `[REDACTED]`; bearer prefixes are
  handled.
- `logRedaction.patterns` adds literal secrets that are always replaced.
- Set `logRedaction.enabled: false` to store raw lines. Unknown keys inside
  `logRedaction` are rejected, so a typo cannot silently weaken redaction.

### Event delivery

`background://log` carries one line per event. Setting `logBatchMs > 0`
coalesces lines into `background://log-batch`:

```jsonc
{
  "entries": [{ "id": "api", "stream": "stdout", "line": "…", "timestamp": 1700000000123 }],
  "dropped": [{ "id": "api", "dropped": 3, "timestamp": 1700000000124 }]
}
```

The event path is best-effort and bounded. If the UI cannot keep up, lines are
dropped from the event stream (they remain in the ring and on disk) and the
drop count is reported in the next `dropped` field. `background://log` also has
an optional `dropped` field for the same purpose. `clear_logs` empties the ring
but does not truncate files.

## Audit history

Each service keeps `historyCapacity` (default 200) audit entries: status
transitions, health changes, restart attempts, and exits. Logs and readiness
changes are not audit entries. Read them with `history(id, limit)` or clear with
`clear_history(id)`.

## Metrics

`metrics(id)` returns phase, health, PID, uptime, restart count, last exit code,
and optional CPU/memory. CPU/memory sampling requires the `metrics` feature and
is currently implemented by the process adapter.

When the control server is enabled, `GET /metrics` serves a Prometheus text
exposition:

| Metric | Meaning |
|---|---|
| `background_service_up` | 1 when the service is running |
| `background_service_restart_attempt` | current restart attempt |
| `background_service_health` | 1 healthy, 0 unhealthy, -1 unknown |
| `background_service_uptime_ms` | uptime, 0 when not running |

## Enable / disable

`disable(id)` stops the service and persists the flag; `enable(id)` clears it.
A disabled service rejects `start`/`restart` with `DISABLED`. Enable does not
start it — call `start` explicitly, and `autoStart` applies again on the next
app launch. See [Configuration](CONFIGURATION.md#enable--disable-and-desired-state).

## Shared service registry

The shared registry lets another process discover endpoints published by the
supervisor. Attach a share contract in code:

```rust
let spec = spec.with_share(ShareConfig {
    name: Some("ml-engine".into()),
    protocol: "http".into(),
    endpoint: "http://127.0.0.1:9527".into(),
    metadata: None,
});
```

or in a service definition (`share` uses the same camelCase shape).

Published entries include service id, alias, protocol, endpoint, metadata, PID,
phase, health, and `updatedAt`. When a process starts a child through the
process adapter, it receives `BACKGROUND_SERVICE_REGISTRY=<path>`.

Properties:

- Writes are atomic (temp file + rename); readers never see partial JSON.
- The owning supervisor is the only writer and refreshes `updatedAt` every
  `sharedRegistryHeartbeatMs` (default 5s).
- A reader treats an entry older than its expected age as stale
  (`SharedRegistrySnapshot::is_stale`).
- A snapshot with an unsupported `version` is rejected.
- An owner lease lock (`<registry>.lock`) prevents two live supervisors from
  writing the same registry. A stale lock is reclaimed after
  `max(3 × heartbeat, 1s)`; a live owner is never displaced.
- Stopped services stay visible with `phase: "stopped"`. A graceful app shutdown
  clears the entries; if the owner crashes, the final snapshot stays on disk and
  becomes stale.

Retrieve entries from Rust with `Background::shared_services()` /
`resolve_shared_service(name)`, or from JS with `getSharedServices()` /
`getSharedService(name)`.

## Control plane

Requires the `control` feature. Enabled by default when a `control` block is
present; otherwise the plugin does not start a server.

```jsonc
"control": {
  "enabled": true,
  "bind": "127.0.0.1:0",
  "staleAfterMs": 30000,
  "heartbeatMs": 5000
}
```

- Bind must be a loopback address; any other address is rejected at startup.
- A random bearer token is generated per run and written to a discovery file
  next to the registry, with owner-only permissions (0600 on Unix). The token is
  compared in constant time by the server.
- The server publishes `/control` (JSON actions) and `/metrics` (Prometheus).
- A fresh discovery file owned by another live process makes startup fail with
  `BUSY`; a stale one is reclaimed. The file is removed on graceful shutdown if
  it still belongs to this server.
- Requests are authenticated and restricted to the loopback interface. The
  client's `Debug` output does not print the token; treat the discovery file
  itself as a secret.

```rust
use tauri_plugin_background::ControlClient;

let client = ControlClient::discover(registry_path)?;
let services = client.list().await?;
client.restart("ml-engine").await?;
```

Supported actions: `list`, `status`, `start`, `stop`, `restart`, `kill`,
`logs`, `metrics`, `states`. The control plane does not expose dynamic
`create`/`reload`; those stay in-process because they need a factory.

Treat the discovery file as a credential: it contains a token valid for the
lifetime of the app process.

## Lifecycle tracing

With the `tracing` feature, the supervisor emits structured events under the
`tauri_plugin_background` target:

- `service registered`
- `service ready`
- `service start failed`
- `service restart scheduled`
- `service stopped`

The plugin never installs a subscriber; the application decides filtering and
format. This is independent of the Tauri event stream.

## Tauri events

| Event | Payload | When |
|---|---|---|
| `background://status` | `{ snapshot }` | phase/status changes |
| `background://health` | `{ id, health, message?, checkedAt }` | liveness changes |
| `background://readiness` | `{ id, readiness, message?, checkedAt }` | readiness changes |
| `background://log` | `{ id, stream?, line?, dropped?, timestamp }` | one log line |
| `background://log-batch` | `{ entries, dropped? }` | batched log lines |
| `background://restart` | `{ id, attempt, delayMs, nextRestartAt, reason }` | restart scheduled |
| `background://exit` | `{ id, exit, willRestart }` | backend exited |
| `background://config` | `{ path, ok, error?, at }` | config file applied/rejected |

Health and status events fire only on real changes, not on every probe tick.

## Shutdown

On app exit the manager stops services in reverse dependency order, respecting
each service's `gracefulTimeoutMs` and `forceTimeoutMs`, with a global
`shutdownTimeoutMs` (default 10s) deadline. Desired-state intent is preserved,
so a service that was running at exit starts again on next launch. Do not issue
new lifecycle commands while shutdown is in progress.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| `DISABLED` on start | service was disabled; call `enable` first |
| `BUSY` at startup | another live process owns the registry/control endpoint |
| `NOT_READY` resolving a typed handle | service not running, or published by a superseded start |
| readiness stays unhealthy | readiness probe failing, or dependency blocked |
| log cursor returns nothing | cursor is equal to the last timestamp; use the returned timestamp |
| control request 401 | discovery file is stale or from a previous run |
