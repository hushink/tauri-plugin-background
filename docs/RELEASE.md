# Release checklist

Rust releases are managed by [release-plz](https://release-plz.dev). The npm
publish is a follow-up job in the same workflow and always uses the version and
tag that release-plz successfully published.

- `.github/workflows/release-plz.yml` — release-plz PR, Rust release, npm release.
- `release-plz.toml` — release-plz configuration.

## Release flow

1. Merge conventional commits into the default branch.
2. The `release-plz-pr` job opens or updates a release PR. release-plz updates
   `Cargo.toml` and `CHANGELOG.md`; the workflow then updates `package.json` on
   the same PR branch to the same version.
3. Review and merge the release PR.
4. On the default branch, the `release-plz-release` job publishes the crate,
   creates the `vX.Y.Z` tag, and creates the GitHub release. release-plz is the
   single source of truth for the Rust version and tag.
5. `publish-npm` waits for the Rust release job, resolves the version from
   `Cargo.toml`, verifies that:
   - the release-plz tag `vX.Y.Z` exists,
   - crates.io has the exact Rust version,
   - `package.json` at that tag has the same version,
   then publishes the npm package at that version.
6. If npm already has the version, the npm job skips the publish. Re-running the
   workflow is safe.

The first crate/package version is published with bootstrap tokens. After the
registry package exists, the workflow automatically uses OIDC trusted
publishing for both registries.

## Local gates

Run these before merging a release PR:

```sh
cargo fmt --all -- --check
cargo clippy --all-features --all-targets -- -D warnings
cargo test --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --all-features --no-deps
cargo deny --all-features check all

pnpm install --frozen-lockfile
pnpm typecheck
pnpm build
pnpm pack --dry-run

cargo package --allow-dirty
```

Fill in `authors`, `repository`, and `homepage` in `Cargo.toml`/`package.json`
with the real repository. The npm publish job injects the current GitHub
repository into `package.json` for provenance; the committed metadata should
still be correct for local use.

## Authentication selection

| Registry | Package missing | Package exists |
|---|---|---|
| crates.io | `CARGO_REGISTRY_TOKEN` secret | release-plz OIDC trusted publishing |
| npm | `NPM_TOKEN` secret | npm OIDC trusted publishing |

- crates.io trusted publishing is implemented by release-plz itself. The
  trusted step has no `CARGO_REGISTRY_TOKEN`; the job grants `id-token: write`.
- New crates cannot be created through crates.io trusted publishing, which is
  why the first release uses the token.
- npm trusted publishing requires npm CLI ≥ 11.5.1 and Node ≥ 22.14.0; the
  workflow installs a current npm 11 and uses Node 24.

## One-time bootstrap (first release)

1. In GitHub repository settings:
   - create the `release` environment (required reviewers recommended),
   - allow GitHub Actions to create and approve pull requests,
   - allow GitHub Actions to create tags (`contents: write`) and permit
     `github-actions[bot]` through any tag protection rules.
2. Add repository or environment secrets:
   - `CARGO_REGISTRY_TOKEN`: crates.io API token with `publish-new` and
     `publish-update` scopes.
   - `NPM_TOKEN`: npm automation/granular token with publish access and 2FA
     bypass suitable for CI.
3. Ensure `Cargo.toml` and `package.json` both contain the intended first
   version (currently `0.1.0`) and commit it to the default branch.
4. Run or push to the default branch. Because release-plz's `release_always` is
   enabled, the first release job may publish the current unpublished
   `Cargo.toml` version immediately; the PR job prepares subsequent versions.
5. After the first Rust and npm releases succeed, configure trusted publishing.

Optional: set `RELEASE_PLZ_TOKEN` (fine-grained PAT with contents and pull
request write) so release-plz-created PRs can trigger normal PR checks. The
default `GITHUB_TOKEN` cannot trigger other workflows.

## Switch to trusted publishing

### crates.io

1. Open the crate on crates.io → **Settings** → **Trusted Publishing**.
2. Add a GitHub publisher:
   - repository owner and name,
   - workflow filename `release-plz.yml`,
   - environment `release`.
3. Optionally enable **Trusted Publishing Only** after the first OIDC release.

### npm

1. Open the package on npmjs.com → **Settings** → **Trusted publishing**.
2. Add a GitHub Actions publisher:
   - repository owner and name,
   - workflow filename `release-plz.yml`,
   - environment `release`.
3. Allow the `publish` action.

### Remove token auth

Delete `CARGO_REGISTRY_TOKEN` and `NPM_TOKEN` after both trusted publishers are
configured. The workflow switches automatically based on package existence, but
removing the secrets prevents accidental token use.

## Version and tag alignment

- `release-plz.toml` sets the tag name to `v{{ version }}`.
- The release PR sync step writes the release-plz version into `package.json`
  before the PR is merged.
- The npm job checks out the release-plz tag and refuses to publish if tags,
  `Cargo.toml`, `package.json`, or the crates.io version disagree.
- The npm job verifies the exact crates.io version exists before publishing.
- release-plz force-pushes its PR branch on updates and discards bot commits.
  The `package.json` sync step runs after every release-plz update, so the
  alignment commit is recreated when needed. This is why the sync commit uses
  the `github-actions[bot]` identity.
- If npm fails after Rust succeeded, re-run the workflow. release-plz sees the
  crate version as already published and the npm job retries only the missing
  npm version.
- If `package.json` at the tag does not match the release version, the npm job
  fails instead of publishing a mismatched version.

## Manual runs and retries

Run the workflow from the default branch:

```sh
gh workflow run release-plz.yml --ref main
```

- Non-default branches are skipped by both release jobs.
- Re-running after a partial failure is supported:
  - release-plz no-ops when the registry already has the version,
  - npm is skipped when the version already exists,
  - npm is retried when the tag and crates.io version exist but npm does not.
- If the release PR branch is force-pushed by release-plz, the package.json
  alignment commit is recreated on the next PR job run.

## Security properties

- `release-plz-pr` has contents and pull-request write, but no registry/OIDC
  permission.
- `release-plz-release` has `contents: write`, `pull-requests: read`, and
  `id-token: write`; it creates the release-plz tag and GitHub release.
- `publish-npm` has `contents: read` and `id-token: write`; it cannot mutate the
  repository or crate tag.
- Bootstrap tokens are passed only to the first-publish steps. Trusted steps run
  without `CARGO_REGISTRY_TOKEN` / `NODE_AUTH_TOKEN`.
- The `release` environment can require human approval before registry writes.
- The workflow does not run from `pull_request_target` or `workflow_run`.

Official documentation:

- [release-plz documentation](https://release-plz.dev)
- [crates.io trusted publishing](https://crates.io/docs/trusted-publishing)
- [npm trusted publishers](https://docs.npmjs.com/trusted-publishers)
