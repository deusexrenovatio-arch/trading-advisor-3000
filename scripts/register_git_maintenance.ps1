# Preview by default. -Apply registers the task without starting it.
[CmdletBinding()]
param(
    [Parameter(Mandatory)][ValidateCount(1, 2)][string[]]$RepoRoots,
    [string]$PythonExe = (Get-Command python.exe -CommandType Application | Select-Object -First 1 -ExpandProperty Source),
    [switch]$Apply
)

$ErrorActionPreference = 'Stop'
$name = 'TA3000-Git-Maintenance'
$description = 'TA3000 bounded Git repack v1, daily at 12:30 MSK.'
$user = [Security.Principal.WindowsIdentity]::GetCurrent()
if ((Get-TimeZone).Id -ne 'Russian Standard Time') { throw 'Expected Russian Standard Time' }
$python = Get-Item -LiteralPath $PythonExe
if ($python.PSIsContainer -or $python.Name -ne 'python.exe' -or $python.FullName -notmatch '^[A-Z]:\\[^%]+$') {
    throw 'Expected a local python.exe'
}

$source = Get-FileHash -LiteralPath "$PSScriptRoot\bounded_repack.py" -Algorithm SHA256
$config = @{
    'maintenance.auto' = 'false'
    'gc.auto' = '0'
    'pack.threads' = '1'
    'pack.windowMemory' = '64m'
    'pack.deltaCacheSize' = '32m'
    'core.bigFileThreshold' = '16m'
}
$plan = @()
foreach ($path in $RepoRoots) {
    $root = (Get-Item -LiteralPath $path -Force).FullName.TrimEnd('\')
    if ($root -notmatch '^[A-Z]:\\[^%]+$' -or $root -in $plan.WorkingDirectory) {
        throw "Expected distinct local repository roots: $path"
    }
    $launcher = Join-Path $root '.git\ta3000\bounded_repack.py'
    if ((Get-FileHash -LiteralPath $launcher -Algorithm SHA256).Hash -ne $source.Hash) {
        throw "Installed launcher differs from source: $launcher"
    }
    foreach ($key in $config.Keys) {
        $value = & 'C:\Program Files\Git\cmd\git.exe' --no-optional-locks -C $root config --get $key
        if ($LASTEXITCODE -ne 0 -or $value -ne $config[$key]) { throw "Check $key in $root" }
    }
    $check = & $python.FullName -I -B -S $launcher --check
    if ($LASTEXITCODE -ne 0) { throw "Launcher check failed in $root. $check" }
    $plan += [pscustomobject]@{
        Execute = $python.FullName
        Arguments = '-I -B -S "{0}" --scheduled' -f $launcher
        WorkingDirectory = $root
    }
}

function Assert-MaintenanceTask($task) {
    $trigger = $task.Triggers[0]
    $settings = $task.Settings
    # Scheduler can return a bare name, qualified account, or literal SID.
    $account = [string]$task.Principal.UserId
    $sid = if ($account -match '^S-\d+-') {
        [Security.Principal.SecurityIdentifier]::new($account)
    } else {
        [Security.Principal.NTAccount]::new($account).Translate([Security.Principal.SecurityIdentifier])
    }
    if ($task.Description -cne $description -or $task.Actions.Count -ne $plan.Count -or
        !$user.User.Equals($sid) -or
        $task.Principal.LogonType -ne 'Interactive' -or $task.Principal.RunLevel -ne 'Limited' -or
        $task.Triggers.Count -ne 1 -or $trigger.DaysInterval -ne 1 -or !$trigger.Enabled -or
        $trigger.StartBoundary -notmatch 'T12:30:00(\.0+)?(\+03:00)?$' -or
        [datetime]$trigger.StartBoundary -gt (Get-Date).Date.AddHours(12.5) -or
        $trigger.EndBoundary -or $trigger.Repetition.Interval -or $trigger.RandomDelay -notin @($null, '', 'PT0S') -or
        !$settings.Enabled -or $settings.StartWhenAvailable -or $settings.WakeToRun -or
        $settings.MultipleInstances -ne 'IgnoreNew' -or $settings.ExecutionTimeLimit -ne 'PT25M') {
        throw "Unexpected task definition. Inspect $name manually."
    }
    for ($i = 0; $i -lt $plan.Count; $i++) {
        foreach ($field in 'Execute', 'Arguments', 'WorkingDirectory') {
            if ($task.Actions[$i].$field -cne $plan[$i].$field) { throw "Unexpected $name action $i ($field)" }
        }
    }
}

$status = 'Preview'
if ($Apply) {
    $task = Get-ScheduledTask -TaskPath '\' | Where-Object TaskName -EQ $name
    if ($task) {
        $status = 'Unchanged'
    } else {
        $actions = foreach ($item in $plan) {
            New-ScheduledTaskAction -Execute $item.Execute -Argument $item.Arguments -WorkingDirectory $item.WorkingDirectory
        }
        $trigger = New-ScheduledTaskTrigger -Daily -At '12:30'
        $principal = New-ScheduledTaskPrincipal -UserId $user.Name -LogonType Interactive -RunLevel Limited
        $settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Minutes 25)
        Register-ScheduledTask -TaskName $name -TaskPath '\' -Description $description -Action $actions `
            -Trigger $trigger -Principal $principal -Settings $settings | Out-Null
        $task = Get-ScheduledTask -TaskName $name -TaskPath '\'
        $status = 'Registered'
    }
    Assert-MaintenanceTask $task
}
[pscustomobject]@{ Status = $status; TaskName = $name; Description = $description; Actions = $plan }
