# Sidecar example

This app demonstrates a **real Tauri `externalBin` sidecar** managed by
`tauri-plugin-background`.

What it validates:

- `plugins.background.services` declarative process service
- `sidecar: true` → Tauri `resolve_external_bin`
- `autoStart: true` → starts on `RunEvent::Ready`
- `processAlive` startup/liveness probe
- stdout/stderr streaming into the shared web UI
- `stdinClose` graceful stop and forced process-tree cleanup
- app exit → supervisor shutdown → sidecar exits

## Prepare the sidecar binary

Tauri expects `binaries/<name>-<target-triple>[.exe]`. Build and copy the helper
binary first:

```powershell
./prepare-sidecar.ps1
```

or on Unix:

```bash
./prepare-sidecar.sh
```

This builds `sidecar/` and copies `background-sidecar-<triple>` into
`src-tauri/binaries/`.

## Run

```powershell
cargo run --manifest-path src-tauri/Cargo.toml
```

The static frontend is shared from `../shared-web`; no npm/Vite build is needed.
The app auto-starts the sidecar, shows its status and logs, and lets you
start/stop/restart/kill it.

## Configuration

The service is declared in `src-tauri/tauri.conf.json`:

```jsonc
{
  "plugins": {
    "background": {
      "services": [
        {
          "id": "sidecar",
          "kind": "process",
          "autoStart": true,
          "config": {
            "program": "background-sidecar",
            "sidecar": true,
            "graceful": { "type": "stdinClose" }
          }
        }
      ]
    }
  }
}
```

`bundle.externalBin` contains `binaries/background-sidecar`; Tauri copies the
target-triple binary next to the app executable during dev/build, and
`resolve_external_bin("background-sidecar")` finds it at runtime.

The sidecar reads stdin until EOF, then exits. The supervisor closes stdin
during graceful stop; if the sidecar ignores it, force kill terminates the
process tree.
