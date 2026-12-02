# Architecture

`tauri-plugin-background` is a supervisor for long-running services that live
inside or beside a Tauri application. The design separates lifecycle decisions
from async side effects and keeps the Tauri layer thin.

## Layers

```
┌──────────────────────────────────────────────────────────────┐
│ Tauri application                                            │
│  commands · events · capabilities · tauri.conf.json          │
├──────────────────────────────────────────────────────────────┤
│ plugin (src/plugin, src/control_plane)                       │
│  Background state · IPC commands · RecordingEventSink        │
├──────────────────────────────────────────────────────────────┤
│ adapters (src/adapters, feature-gated)                       │
│  process · task · http · observe · grpc-client · websocket   │
├──────────────────────────────────────────────────────────────┤
│ core (src/core)                                              │
│  ServiceManager · ServiceActor · LifecycleState · policies   │
│  logs · history · typed registry · discovery · state store   │
└──────────────────────────────────────────────────────────────┘
```

`core` is written without `tauri` imports. Today this is a code convention
enforced by review; the intended next step is a workspace split so the
dependency boundary is enforced by Cargo.

## One actor per service

`ServiceManager` owns a registry of `ServiceHandle`s. Each handle owns:

- an `mpsc` command channel (`Start`, `Stop`, `Restart`, `Kill`, `Metrics`),
- a `watch` channel with the latest `ServiceSnapshot`,
- one `ServiceActor` task.

The actor owns all async work (preflight, start, startup probes, liveness
probes, backoff timers) and serializes state transitions. `LifecycleState` is a
pure state machine: it decides whether a start/stop/kill is legal and produces
snapshots, while the actor performs the side effects.

Phases: `Stopped → Starting → Running → Stopping → Stopped`, plus `Restarting`
between failed attempts and `Failed` when no restart remains. Health is
orthogonal to phase.

`health.probe` is the liveness probe. An optional `startup_probe` gates the
transition out of `Starting`, and an optional `readiness_probe` gates
dependents through a separate watch channel. Without them, both fall back to the
liveness probe, preserving the single-probe behavior.

## Dependencies

`ServiceSpec::depends_on` forms a DAG. Starting a service recursively starts
dependencies first and waits for them to become ready. Stopping and killing walk
dependents first. `healthy_dependencies` optionally waits for `health ==
healthy` rather than merely `running`.

Restarts of a dependency can propagate to active dependents
(`restart_dependents`, default on), so a replaced instance is not observed by a
dependent that still holds the old connection.

## Event and observability pipeline

```
Service/actor/adapters
        │ ServiceEvent
        ▼
EventSink (trait)
        │
        ▼ plugin
RecordingEventSink
  1. redact log lines
  2. append to LogBuffer (monotonic per-service timestamps)
  3. append auditable events to HistoryBuffer
  4. forward to TauriEventSink
        │
        ▼
TauriEventSink
  - Status/Health/Restart/Exit/Config → Tauri events
  - Log → bounded channel → per-line or batched events
```

Design rules:

- A periodic health probe that observes the same status must not republish a
  full `Status` snapshot or write an audit entry. Only real transitions emit
  events.
- Logs are recorded before being forwarded, so a slow webview cannot erase the
  in-memory history.
- The log channel is bounded and best-effort; dropped lines are reported with a
  count. File writes are offloaded to a dedicated thread and flushed
  periodically.
- Log timestamps are strictly increasing per service so a millisecond cursor
  cannot skip same-millisecond lines.
- With the optional `tracing` feature, lifecycle transitions are also emitted
  as structured `tracing` events. The library never installs a subscriber.

## Persistence

- `stateFile` stores the disabled set and the desired lifecycle state
  (`running` / `stopped`). Batch operations (`auto_start_all`, `stop_all`)
  update the desired map in memory and persist it once.
- `configFile` is polled, diffed, and applied transactionally. All specs are
  built before any mutation; failures restore the previous specs and active
  state.
- Log files rotate at `logMaxFileBytes`, keeping one backup. Unsafe service ids
  get a stable hash suffix so two ids cannot share a file.

## Cross-process concerns

### Shared registry

The owner writes a JSON registry atomically and refreshes `updatedAt` on a
heartbeat. A sibling `<registry>.lock` file is an owner lease: a second live
owner fails to start, and a lock whose mtime is stale is reclaimed. Readers
validate the registry `version` and can use `isStale` to ignore a dead owner.

### Control plane

The control server binds to loopback only, generates a random bearer token,
writes it to `<registry>.control.json` with `0600` permissions on Unix, compares
tokens in constant time, and enforces a single live owner using a stale-aware
discovery file. It exposes control operations and a Prometheus text endpoint;
it does not proxy service traffic.

## Typed in-process handles

Adapters publish clients with `ServiceKey<T>` and a start generation. The
supervisor marks values ready only when the service reaches `running` and
removes them on stop/failure/restart. A cancelled start cannot publish a stale
client after a newer generation has begun.

## Invariants and known limitations

Invariants:

- One actor serializes all lifecycle transitions for a service.
- `LifecycleState` has no async side effects and is unit tested directly.
- Commands are idempotent where possible (`AlreadyRunning`,
  `AlreadyStopped`).
- Shutdown escalates from graceful to force using configured budgets.
- Public error codes are machine-readable and stable within a major version.

Known limitations / planned work:

- `core` is Tauri-independent by convention, not by Cargo boundary (workspace
  split planned).
- `HealthSpec` supports optional startup and readiness probes, but liveness and
  readiness still share one timing/policy and the public snapshot exposes only
  the liveness health.
- Readiness transitions are exposed as `background://readiness` events and the
  `readiness` command; the snapshot itself still exposes only liveness health.
- Health ticks are already coalesced, but a general snapshot diff (beyond
  health) remains future work.
