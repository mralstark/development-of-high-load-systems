param(
    [Parameter(Mandatory=$true)][string]$Pythonw,
    [string]$ControlDir = "$env:LOCALAPPDATA\BigData025"
)
$ErrorActionPreference = 'Stop'
$watchScript = Join-Path $PSScriptRoot 'host_watch.py'
if (!(Test-Path -LiteralPath $Pythonw) -or !(Test-Path -LiteralPath $watchScript)) {
    throw 'Pythonw and host_watch.py must exist.'
}
New-Item -ItemType Directory -Force -Path $ControlDir | Out-Null
$taskUser = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$taskArgs = '"{0}" "{1}"' -f $watchScript, $ControlDir
$taskAction = New-ScheduledTaskAction -Execute $Pythonw -Argument $taskArgs -WorkingDirectory $ControlDir
$taskTrigger = New-ScheduledTaskTrigger -AtLogOn -User $taskUser
$taskPrincipal = New-ScheduledTaskPrincipal -UserId $taskUser -LogonType Interactive -RunLevel Limited
$taskSettings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable -ExecutionTimeLimit ([TimeSpan]::Zero) -MultipleInstances IgnoreNew -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) -Hidden
$taskName = 'BigData-025 Runtime Watch'
$existingTask = Get-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue
if ($existingTask) {
    Stop-ScheduledTask -TaskName $taskName
    $pidPath = Join-Path $ControlDir 'host-watch.pid'
    if (Test-Path -LiteralPath $pidPath) {
        $previousWatchPid = [int](Get-Content -LiteralPath $pidPath -Raw)
        Wait-Process -Id $previousWatchPid -Timeout 10 -ErrorAction SilentlyContinue
    }
}
Register-ScheduledTask -TaskName $taskName -Action $taskAction -Trigger $taskTrigger -Principal $taskPrincipal -Settings $taskSettings -Description 'Supervise the dedicated LR1 WSL and the real 24-hour collection.' -Force | Out-Null
Start-ScheduledTask -TaskName $taskName
Get-ScheduledTask -TaskName $taskName | Select-Object TaskName, State
