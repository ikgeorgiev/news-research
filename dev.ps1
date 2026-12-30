[CmdletBinding()]
param(
    [switch]$StartDb,
    [switch]$DisableScheduler
)

$ErrorActionPreference = "Stop"

$inDocker = Get-NetTCPConnection -State Listen -LocalPort 3005, 8001 -ErrorAction SilentlyContinue |
    Where-Object { (Get-Process -Id $_.OwningProcess -ErrorAction SilentlyContinue).ProcessName -match 'docker|wslrelay' }
if ($inDocker) {
    Write-Host "The app already runs in Docker. Run .\stop first, and .\start when you are done." -ForegroundColor Yellow
    exit 1
}

if ($StartDb) {
    Push-Location $PSScriptRoot
    try {
        & "$PSScriptRoot\dev-db.ps1" -Wait
    }
    finally {
        Pop-Location
    }
}

# Separate PowerShell processes keep each helper's environment and working
# directory isolated while sharing this terminal for logs and Ctrl+C.
$shell = (Get-Process -Id $PID).Path
$servers = @{}
$failed = $false
try {
    Write-Host "Starting backend and frontend. Press Ctrl+C to stop both."
    foreach ($name in "backend", "frontend") {
        $start = [System.Diagnostics.ProcessStartInfo]::new()
        $start.FileName = $shell
        $start.UseShellExecute = $false
        $start.Arguments = "-NoProfile -File `"$PSScriptRoot\dev-$name.ps1`""
        if ($name -eq "backend" -and $DisableScheduler) {
            $start.Arguments += " -DisableScheduler"
        }
        $servers[$name] = [System.Diagnostics.Process]::Start($start)
    }

    while ($true) {
        foreach ($name in $servers.Keys) {
            if ($servers[$name].HasExited) {
                $failed = $true
                throw "The $name stopped (exit code $($servers[$name].ExitCode)). See the output above."
            }
        }
        Start-Sleep -Milliseconds 500
    }
}
finally {
    # Ctrl+C also reaches the servers. The backend then finishes the downloads it
    # has started, which can take several seconds. Allow that before forcing
    # cleanup. Skip the wait if a helper failed.
    $graceMs = if ($servers.Count -eq 2 -and -not $failed) { 15000 } else { 0 }
    foreach ($server in $servers.Values) {
        if (-not $server.WaitForExit($graceMs)) {
            # Include npm, Next.js and Uvicorn's reload workers on Windows.
            taskkill.exe /PID $server.Id /T /F | Out-Null
        }
        $server.Dispose()
    }
}
