# Stops the app that .\start runs in Docker. It then stays off, also after a restart of
# Windows, until .\start runs again. The database keeps running.
[CmdletBinding()]
param()

$ErrorActionPreference = "Stop"

Push-Location $PSScriptRoot
try {
    docker compose stop frontend backend
    if ($LASTEXITCODE -ne 0) {
        exit 1
    }
}
finally {
    Pop-Location
}
Write-Host "The app is stopped. To start it again, run .\start"
