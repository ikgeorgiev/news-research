[CmdletBinding(SupportsShouldProcess = $true)]
param(
    [switch]$Dependencies
)

$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $MyInvocation.MyCommand.Path

$pathsToRemove = @(
    "_tmpbuild",
    ".coverage",
    "coverage",
    "coverage.xml",
    "htmlcov",
    ".pytest_cache",
    ".ruff_cache",
    "__pycache__",
    "backend\.coverage",
    "backend\coverage",
    "backend\coverage.xml",
    "backend\htmlcov",
    "backend\.pytest_cache",
    "backend\.ruff_cache",
    "frontend\coverage",
    "frontend\.next",
    "frontend\next-env.d.ts",
    "frontend\tsconfig.tsbuildinfo"
)

if ($Dependencies) {
    $pathsToRemove += @(
        "backend\.venv",
        "frontend\node_modules"
    )
}

:generatedPath foreach ($relativePath in $pathsToRemove) {
    $targetPath = $repoRoot
    foreach ($component in $relativePath.Split('\')) {
        $targetPath = Join-Path $targetPath $component
        $target = Get-Item -LiteralPath $targetPath -Force -ErrorAction SilentlyContinue
        if (-not $target -or ($target.Attributes -band [System.IO.FileAttributes]::ReparsePoint)) {
            continue generatedPath
        }
    }
    if ($PSCmdlet.ShouldProcess($targetPath, "Remove generated path")) {
        Write-Host "Removing $relativePath"
        Remove-Item -LiteralPath $targetPath -Recurse -Force
    }
}

function Get-CodeCacheDirectory([string]$Path) {
    foreach ($child in Get-ChildItem -LiteralPath $Path -Directory -Force) {
        if ($child.Attributes -band [System.IO.FileAttributes]::ReparsePoint) {
            continue
        }
        if ($child.Name -in @("__pycache__", ".pytest_cache", ".ruff_cache")) {
            $child
        }
        elseif ($child.Name -notin @(".tmp", ".venv", "node_modules", ".next")) {
            Get-CodeCacheDirectory $child.FullName
        }
    }
}

# Research captures live under .tmp. Search only the project's code trees for caches.
foreach ($source in @("backend", "deploy", "frontend", "tools")) {
    $codeRoot = Get-Item -LiteralPath (Join-Path $repoRoot $source) -ErrorAction SilentlyContinue
    if ($codeRoot -and $codeRoot.PSIsContainer -and -not ($codeRoot.Attributes -band [System.IO.FileAttributes]::ReparsePoint)) {
        foreach ($cache in Get-CodeCacheDirectory $codeRoot.FullName) {
            if ($PSCmdlet.ShouldProcess($cache.FullName, "Remove generated directory")) {
                Remove-Item -LiteralPath $cache.FullName -Recurse -Force
            }
        }
    }
}
