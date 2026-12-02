#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
triple="$(rustc -vV | sed -n 's/^host: //p')"

case "$(uname -s)" in
  MINGW* | MSYS* | CYGWIN*) extension=".exe" ;;
  *) extension="" ;;
esac

cargo build --manifest-path "$root/sidecar/Cargo.toml"

mkdir -p "$root/src-tauri/binaries"
cp "$root/sidecar/target/debug/background-sidecar$extension" \
   "$root/src-tauri/binaries/background-sidecar-$triple$extension"

echo "Prepared $root/src-tauri/binaries/background-sidecar-$triple$extension"
