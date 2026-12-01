param()
$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent $PSScriptRoot
$pythonPath = Join-Path $repoRoot '.venv/Scripts/python.exe'
if (-not (Test-Path -LiteralPath $pythonPath -PathType Leaf)) {
    throw 'Project Python environment is missing.'
}
$runDirectory = Join-Path $repoRoot ('data/defense/avro-' + [Guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $runDirectory | Out-Null
$previousEncoding = [Console]::OutputEncoding
$previousPythonEncoding = $env:PYTHONIOENCODING
$previousUtf8 = $env:PYTHONUTF8
Push-Location -LiteralPath $repoRoot
try {
    [Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
    $env:PYTHONIOENCODING = 'utf-8'
    $env:PYTHONUTF8 = '1'
    foreach ($version in @('v1', 'v2')) {
        & $pythonPath (Join-Path $repoRoot 'schemas/check.py') --raw (Join-Path $repoRoot 'data/raw') `
            --hour 2026-10-19T02 --version $version `
            --output (Join-Path $runDirectory ('hour-' + $version + '.avro')) `
            --report (Join-Path $runDirectory ('check-' + $version + '.json'))
        if ($LASTEXITCODE -ne 0) { throw ('Avro verification failed: ' + $version) }
    }
    Write-Output ('New local Avro files and reports: ' + $runDirectory)
    Write-Output 'Existing raw, Parquet, S3 and saved reports were not replaced.'
}
finally {
    [Console]::OutputEncoding = $previousEncoding
    $env:PYTHONIOENCODING = $previousPythonEncoding
    $env:PYTHONUTF8 = $previousUtf8
    Pop-Location
}
