$ErrorActionPreference = "Stop"

$root = Split-Path -Parent $MyInvocation.MyCommand.Path
$isWindowsHost = $env:OS -eq "Windows_NT" -or $IsWindows
$extension = if ($isWindowsHost) { ".exe" } else { "" }

$triple = (& rustc -vV | Select-String "^host: ").ToString().Split(": ")[1].Trim()

cargo build --manifest-path (Join-Path $root "sidecar/Cargo.toml")

$source = Join-Path $root "sidecar/target/debug/background-sidecar$extension"
$destinationDir = Join-Path $root "src-tauri/binaries"
$destination = Join-Path $destinationDir "background-sidecar-$triple$extension"

New-Item -ItemType Directory -Force $destinationDir | Out-Null
Copy-Item -Force $source $destination

Write-Host "Prepared $destination"
