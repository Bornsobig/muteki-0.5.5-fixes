param(
    [string]$PiNodeModules = "F:\MUteki\runtime\pi-coding-agent\node_modules",
    [string]$WorkerImage = "ghcr.io/fishcodetech/muteki-worker:v0.5.5"
)

$ErrorActionPreference = "Stop"
$destination = Join-Path $PiNodeModules "jiti"
if (Test-Path -LiteralPath (Join-Path $destination "package.json")) {
    Write-Host "jiti already present: $destination"
    exit 0
}

if (!(Test-Path -LiteralPath $PiNodeModules)) {
    throw "Pi node_modules directory not found: $PiNodeModules"
}

docker run --rm --network none --entrypoint /bin/sh `
    -v "${PiNodeModules}:/target" `
    $WorkerImage `
    -c "set -eu; test ! -e /target/jiti; cp -a /usr/local/lib/node_modules/@earendil-works/pi-coding-agent/node_modules/jiti /target/jiti; test -f /target/jiti/package.json"

Write-Host "Installed jiti 2.7.0 into $destination"
