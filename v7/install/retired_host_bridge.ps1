$ErrorActionPreference = 'Stop'

# r6 installed a per-user Run entry and optionally used a one-shot setup task.
$localAppData = [Environment]::GetFolderPath('LocalApplicationData')
if (!$localAppData) { throw 'Local AppData is unavailable' }
$root = Join-Path $localAppData 'MyceliumHostBridge'
$helper = Join-Path $root 'myce-host-bridge.exe'
$config = Join-Path $root 'bridge.json'
$name = 'MyceliumHostBridge'
$expectedCommand = '"' + $helper + '" serve'

$scheduler = New-Object -ComObject 'Schedule.Service'
$scheduler.Connect()
$folder = $scheduler.GetFolder('\')
$task = $folder.GetTasks(1) | Where-Object Name -eq 'MyceliumHostBridge-Setup'
if ($task -and $task.Definition.Actions.Count -eq 1) {
    $action = $task.Definition.Actions.Item(1)
    if ($action.Type -eq 0 -and [IO.Path]::GetFileName($action.Path) -eq 'powershell.exe' -and
        $action.Arguments -match '(?i)-File "[^"]+\\Setup\.ps1" -Action (Install|Uninstall) -Receipt "[^"]+" -TaskName MyceliumHostBridge-Setup$') {
        if ($task.State -in 2, 4) { throw 'Wait for the retired host bridge setup task to finish, then retry' }
        $folder.DeleteTask($task.Name, 0)
    }
}

$run = [Microsoft.Win32.Registry]::CurrentUser.OpenSubKey('Software\Microsoft\Windows\CurrentVersion\Run', $true)
try {
    $command = if ($run) { $run.GetValue($name) }
    if ($null -ne $command -and $command -ne $expectedCommand) { return }
    if ([IO.Directory]::Exists($root)) {
        foreach ($path in @($root, $config, $helper)) {
            try {
                $attributes = [IO.File]::GetAttributes($path)
            } catch [IO.FileNotFoundException] {
                continue
            }
            if ($attributes -band [IO.FileAttributes]::ReparsePoint) {
                throw 'The retired host bridge path is a reparse point'
            }
        }
    }
    if ($null -ne $command) { $run.DeleteValue($name, $false) }
} finally {
    if ($run) { $run.Dispose() }
}

if (![IO.Directory]::Exists($root)) { return }
# Revocation makes the r6 process exit on its next one-second config check.
[IO.File]::Delete($config)
$deadline = [DateTime]::UtcNow.AddSeconds(5)
while ($true) {
    try {
        [IO.File]::Delete($helper)
        break
    } catch [IO.IOException] {
        if ([DateTime]::UtcNow -ge $deadline) { throw }
        Start-Sleep -Milliseconds 100
    }
}
if ([IO.Directory]::GetFileSystemEntries($root).Length -eq 0) {
    [IO.Directory]::Delete($root)
}
