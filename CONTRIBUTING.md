# Contributing

Thanks for helping improve `tauri-plugin-background`.

## Prerequisites

- Rust **1.95** or newer (`rust-toolchain` is not pinned; CI uses stable and
  checks the MSRV).
- Node 22 and pnpm 12 for the TypeScript package.
- On Linux, the Tauri development packages listed in `.github/workflows/ci.yml`.

## Development commands

```sh
cargo fmt --all -- --check
cargo clippy --all-features --all-targets -- -D warnings
cargo test --all-features
pnpm typecheck
pnpm build
```

The project follows strict test-driven development:

1. Write a failing test that describes the behavior.
2. Implement the minimum code to make it pass.
3. Refactor with all tests green.

Existing tests are the specification. Do not edit, weaken, or skip them without
explicit maintainer approval. If a test appears wrong, explain the conflict and
wait for agreement.

## Examples

```sh
# Full Tauri integration (heartbeat task + status/log UI)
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

## Generated TypeScript bindings

Rust types are exported by `ts-rs`:

```sh
cargo test --lib export_bindings
```

Generated files live in `guest-js/src/bindings` and are committed. CI fails when
they drift from the Rust types. If you add a public serialized type, add the
usual `#[cfg_attr(test, derive(ts_rs::TS))]` and
`#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]`
attributes and export the generated type from
`guest-js/src/bindings/index.ts`.

## Feature flags

Adapters are feature-gated. A change that touches feature wiring should be
checked at least with:

```sh
cargo check --no-default-features
cargo check --all-features --all-targets
```

CI also runs a feature-combination matrix covering each adapter and common
pairs.

## CI

The workflow includes:

- `cargo fmt`, `clippy -D warnings`, and the full test suite on Windows, macOS,
  and Linux,
- MSRV check on Rust 1.95,
- TypeScript typecheck, build, and `pnpm pack --dry-run`,
- `cargo package`,
- `cargo deny`,
- sidecar and example app builds,
- a feature-combination matrix,
- `cargo nextest` and `cargo llvm-cov` coverage on Linux,
- `cargo-semver-checks` against the PR base branch (informational until the
  first crates.io release establishes a baseline).

All GitHub Actions are pinned to commit SHAs with a `# vN` comment. Update the
pin and the comment together when upgrading an action.

## Releasing

Releases are automated with [release-plz](https://release-plz.dev). See
[docs/RELEASE.md](docs/RELEASE.md) for bootstrap, trusted publishing, and
version-alignment rules. Do not bump versions or publish manually.

## Pull request checklist

- [ ] A failing test was added first (or the behavior is already covered).
- [ ] `cargo fmt --all -- --check` passes.
- [ ] `cargo clippy --all-features --all-targets -- -D warnings` passes.
- [ ] `cargo test --all-features` passes.
- [ ] `pnpm typecheck` and `pnpm build` pass for TypeScript changes.
- [ ] Generated bindings are committed and free of unrelated diffs.
- [ ] Public API changes are documented in the relevant `docs/` page (and in
      the README when the landing page needs it).
- [ ] Security-relevant changes are reflected in `SECURITY.md`.
