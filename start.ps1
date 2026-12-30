# Builds the app from this folder and runs it in Docker. Docker then starts it when
# you sign in to Windows, and again after a crash. Run this again to update the app.
[CmdletBinding()]
param()

$ErrorActionPreference = "Stop"

function Quit([string]$Message) {
    Write-Host $Message -ForegroundColor Yellow
    exit 1
}

# cmd keeps Docker's warnings from ending this script in Windows PowerShell.
cmd /c "docker info >nul 2>&1"
if ($LASTEXITCODE -ne 0) {
    Quit "Docker is not running. Start Docker Desktop, then run .\start again."
}

$others = @(
    Get-NetTCPConnection -State Listen -LocalPort 3005, 8001 -ErrorAction SilentlyContinue |
        ForEach-Object { (Get-Process -Id $_.OwningProcess -ErrorAction SilentlyContinue).ProcessName } |
        Where-Object { $_ -and $_ -notmatch 'docker|wslrelay' }
)
if ($others) {
    Quit "The app already runs from .\dev. Press Ctrl+C in that terminal, then run .\start again."
}

# The page and the API find each other at these addresses, whatever .env says.
$fixed = @{
    BACKEND_PORT         = "8001"
    FRONTEND_PORT        = "3005"
    NEXT_PUBLIC_API_BASE = "http://127.0.0.1:8001"
    CORS_ORIGINS         = "http://localhost:3005,http://127.0.0.1:3005"
}
$previous = @{}
foreach ($key in $fixed.Keys) {
    $previous[$key] = [Environment]::GetEnvironmentVariable($key)
    Set-Item -LiteralPath "Env:$key" -Value $fixed[$key]
}

Push-Location $PSScriptRoot
try {
    # The running copy keeps working until the new one is built.
    docker compose build backend frontend
    if ($LASTEXITCODE -ne 0) {
        Quit "The app could not be built. Nothing was changed."
    }
    docker compose up -d --wait --wait-timeout 240 db backend frontend
    if ($LASTEXITCODE -ne 0) {
        Quit "The app did not start. To see why, run: docker compose logs --tail 50 backend"
    }
    # Each update leaves the replaced images behind.
    $project = docker compose ps backend --format "{{.Project}}"
    docker image prune -f --filter "label=com.docker.compose.project=$project" | Out-Null
}
finally {
    Pop-Location
    foreach ($key in $previous.Keys) {
        if ($null -eq $previous[$key]) {
            Remove-Item -LiteralPath "Env:$key" -ErrorAction SilentlyContinue
        }
        else {
            Set-Item -LiteralPath "Env:$key" -Value $previous[$key]
        }
    }
}

$startup = Get-ItemProperty "HKCU:\Software\Microsoft\Windows\CurrentVersion\Run" -ErrorAction SilentlyContinue
if (-not $startup."Docker Desktop") {
    Write-Warning "Docker Desktop does not start with Windows. Turn on 'Start Docker Desktop when you sign in' in its settings."
}
Write-Host "The app is running: http://127.0.0.1:3005"
Write-Host "It starts by itself from now on. To stop it, run .\stop"
