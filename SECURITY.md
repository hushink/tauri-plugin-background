# Security

## Supported versions

Security fixes are applied to the latest published `0.1.x` release.

## Reporting a vulnerability

Please do not open a public issue for a suspected vulnerability. Use GitHub's
private vulnerability reporting:

1. Open the repository's **Security** tab.
2. Choose **Report a vulnerability**.
3. Include affected versions, a reproduction, and the impact you expect.

We will acknowledge the report and coordinate a fix and disclosure.

## Security model

This plugin starts and supervises processes and tasks with the privileges of the
host application. Treat service definitions, sidecar binaries, and `tauri.conf`
permissions as trusted code.

### Process and task services

- `process` services execute the configured `program` and arguments. They are
  not sandboxed; the plugin does not restrict filesystem, network, or child
  process access.
- `sidecar: true` resolves binaries through Tauri's `externalBin` resolver.
- Force stop kills the process tree on a best-effort basis (Windows Job Object /
  Unix process group). Graceful strategies are advisory.
- Managed child processes receive `BACKGROUND_SERVICE_REGISTRY` with the
  registry path. Do not put secrets in that path.

### Local control plane

- Only loopback bind addresses are accepted.
- Requests require `Authorization: Bearer <token>`; the token is compared in
  constant time.
- The discovery file is written atomically and with `0600` permissions on Unix.
  On Windows, protect the app data directory with normal user ACLs.
- The server is plain HTTP on loopback. Do not reverse-proxy it, expose it on a
  LAN interface, or treat it as a public API.
- A single live owner is enforced; stale discovery files are replaced.

### Shared-service registry

- The registry is a JSON file written atomically with `0600` permissions on
  Unix. It contains service ids, protocols, endpoints, PIDs, health, and
  optional metadata.
- A sibling `<registry>.lock` owner lease prevents a second live process from
  taking over. Stale locks are reclaimed after `max(3 × heartbeat, 1s)`.
- The registry is discovery metadata only; it does not proxy traffic. Endpoints
  are reachable according to the service's own network exposure.
- Do not store credentials in `share.metadata` or `share.endpoint`; local
  processes and the frontend can read them.

### Logs and redaction

- Redaction is pattern-based and best-effort. It covers common
  `password`/`token`/`authorization` assignments and configured literal
  patterns, but it cannot detect arbitrary secrets or encoded values.
- Unknown fields in `logRedaction` are rejected so a typo cannot silently
  disable the secure default.
- In-memory and forwarded log lines are redacted. Direct `LogBuffer` users are
  responsible for their own policy.
- Log files follow the process umask. If logs may contain sensitive data,
  restrict the log directory's permissions or disable `logDir`.

### Frontend permissions

- `background:default` allows read-only queries plus `start`, `stop`, and
  `restart`.
- Destructive or definition-changing commands (`kill`, `stop_all`, `create`,
  `remove`, `reload`, `reload_config`, `clear_logs`, `clear_history`,
  `enable`, `disable`) require separate permissions.
- Use command scopes (`allow` / `deny` with `{ "id": ... }`) to restrict which
  services a window may control.
- Do not grant destructive permissions to webviews that render untrusted
  remote content.

### Configuration

The root plugin configuration and `logRedaction` reject unknown fields. This is
intentional: a misspelled key must fail loudly rather than silently retain a
default that may be less secure.

## Dependency policy

- `cargo deny` runs in CI for advisories, licenses, and sources.
- `Cargo.lock` is committed.
- TLS for HTTP/WebSocket probes and clients uses `rustls`.
