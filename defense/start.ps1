param(
    [ValidateSet('2', '3', 'all')][string]$Lab = 'all',
    [switch]$ProofsOnly,
    [switch]$Json
)
$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent $PSScriptRoot
$pythonPath = Join-Path $repoRoot '.venv/Scripts/python.exe'
if (-not (Test-Path -LiteralPath $pythonPath -PathType Leaf)) {
    throw 'Project .venv/Scripts/python.exe is missing. Prepare the existing course environment first.'
}
$previousEncoding = [Console]::OutputEncoding
$previousPythonEncoding = $env:PYTHONIOENCODING
$previousUtf8 = $env:PYTHONUTF8
$pythonArguments = @((Join-Path $repoRoot 'jobs/defense_2_3.py'), '--lab', $Lab)
if ($ProofsOnly) { $pythonArguments += '--proofs-only' }
if ($Json) { $pythonArguments += '--json' }
$code = 1
Push-Location -LiteralPath $repoRoot
try {
    [Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
    $env:PYTHONIOENCODING = 'utf-8'
    $env:PYTHONUTF8 = '1'
    & $pythonPath @pythonArguments
    $code = $LASTEXITCODE
}
finally {
    [Console]::OutputEncoding = $previousEncoding
    $env:PYTHONIOENCODING = $previousPythonEncoding
    $env:PYTHONUTF8 = $previousUtf8
    Pop-Location
}
exit $code
