param(
    [Parameter(Mandatory)][string] $Msi,
    [Parameter(Mandatory)][string] $PreviousMsi,
    [Parameter(Mandatory)][string] $PreviousVersion,
    [Parameter(Mandatory)][string] $Version
)
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
$install = Join-Path $env:ProgramFiles 'Mycelium'
$worker = Join-Path $install 'myce.exe'

function Install-Msi([string] $Action, [string] $Path, [string] $Phase) {
    $Path = (Resolve-Path -LiteralPath $Path).ProviderPath
    $log = Join-Path $env:RUNNER_TEMP "mycelium-$Phase.log"
    $process = Start-Process msiexec.exe -Wait -PassThru -ArgumentList @(
        $Action, "`"$Path`"", '/quiet', '/norestart', '/l*v', "`"$log`"")
    if ($process.ExitCode -ne 0) {
        Get-Content -LiteralPath $log -Tail 80
        throw "MSI $Phase exited $($process.ExitCode)"
    }
}

function Assert-Install([string] $Version) {
    foreach ($file in @('Mycelium.exe', 'myce.exe', 'myce-linux-amd64')) {
        if (!(Test-Path -LiteralPath (Join-Path $install $file) -PathType Leaf)) {
            throw "The installed payload is missing $file"
        }
    }
    $shortcut = Join-Path ([Environment]::GetFolderPath('CommonPrograms')) 'Mycelium.lnk'
    if (!(Test-Path -LiteralPath $shortcut)) { throw 'Start menu shortcut missing' }
    & $worker version --expect-os windows --expect-arch amd64 --expect-version $Version
    if ((& $worker _personal-windows status | Out-String).Trim() -ne 'setup') {
        throw 'An unconfigured installation must start Off and ask for an invite.'
    }
}

# The finish page, read from the built MSI's tables: a "Launch Mycelium"
# box ticked by default, and Finish running the launch action for the
# installed app only while it is ticked.
function Msi-Rows([string] $Sql) {
    $installer = New-Object -ComObject WindowsInstaller.Installer
    $db = $installer.GetType().InvokeMember('OpenDatabase', 'InvokeMethod', $null, $installer, @((Resolve-Path -LiteralPath $Msi).ProviderPath, 0))
    $view = $db.GetType().InvokeMember('OpenView', 'InvokeMethod', $null, $db, @($Sql))
    $view.GetType().InvokeMember('Execute', 'InvokeMethod', $null, $view, $null) | Out-Null
    $rows = @()
    while ($record = $view.GetType().InvokeMember('Fetch', 'InvokeMethod', $null, $view, $null)) {
        $count = $record.GetType().InvokeMember('FieldCount', 'GetProperty', $null, $record, $null)
        $rows += ,@(1..$count | ForEach-Object { $record.GetType().InvokeMember('StringData', 'GetProperty', $null, $record, @($_)) })
    }
    $view.GetType().InvokeMember('Close', 'InvokeMethod', $null, $view, $null) | Out-Null
    return ,$rows
}
function Msi-Property([string] $Name) {
    $rows = Msi-Rows "SELECT ``Value`` FROM ``Property`` WHERE ``Property`` = '$Name'"
    if ($rows.Count -ne 1) { throw "The MSI has no $Name property" }
    return $rows[0][0]
}
if ((Msi-Property 'WIXUI_EXITDIALOGOPTIONALCHECKBOXTEXT') -ne 'Launch Mycelium') { throw 'The finish page does not offer Launch Mycelium' }
if ((Msi-Property 'WIXUI_EXITDIALOGOPTIONALCHECKBOX') -ne '1') { throw 'Launch Mycelium is not ticked by default' }
$box = Msi-Rows "SELECT ``Type``, ``Property`` FROM ``Control`` WHERE ``Dialog_`` = 'ExitDialog' AND ``Property`` = 'WIXUI_EXITDIALOGOPTIONALCHECKBOX'"
if ($box.Count -ne 1 -or $box[0][0] -ne 'CheckBox') { throw 'The finish page has no Launch Mycelium checkbox' }
$finish = Msi-Rows "SELECT ``Condition`` FROM ``ControlEvent`` WHERE ``Dialog_`` = 'ExitDialog' AND ``Control_`` = 'Finish' AND ``Event`` = 'DoAction' AND ``Argument`` = 'LaunchMycelium'"
if ($finish.Count -ne 1 -or $finish[0][0] -notmatch 'WIXUI_EXITDIALOGOPTIONALCHECKBOX\s*=\s*1') { throw 'Finish does not launch Mycelium when the box is ticked' }
$action = Msi-Rows "SELECT ``Source``, ``Target`` FROM ``CustomAction`` WHERE ``Action`` = 'LaunchMycelium'"
if ($action.Count -ne 1 -or $action[0][1] -ne 'WixShellExec') { throw 'The launch action is not a shell launch' }
if ((Msi-Property 'WixShellExecTarget') -ne '[#Tray]') { throw 'The launch action does not target the installed app' }
$tray = Msi-Rows "SELECT ``FileName`` FROM ``File`` WHERE ``File`` = 'Tray'"
if ($tray.Count -ne 1 -or $tray[0][0] -notmatch 'Mycelium\.exe$') { throw 'The launch target is not Mycelium.exe' }

Install-Msi '/i' $PreviousMsi 'install'
Assert-Install $PreviousVersion
$key = 'HKLM:\SOFTWARE\MyceliumWindowsRunner'
$user = Get-ItemPropertyValue -LiteralPath $key -Name User
$runner = Get-LocalUser -Name $user
$manager = Get-LocalGroup -SID 'S-1-5-32-544'
if (Get-LocalGroupMember -Group $manager | Where-Object SID -eq $runner.SID) {
    throw 'The native runner account is an administrator.'
}
$marker = Join-Path $env:LOCALAPPDATA 'Mycelium/worker/installer-test-marker'
Set-Content -LiteralPath $marker -Value 'retained worker data'

$bridge = Join-Path $env:LOCALAPPDATA 'MyceliumHostBridge'
$helper = Join-Path $bridge 'myce-host-bridge.exe'
$config = Join-Path $bridge 'bridge.json'
$keep = Join-Path $bridge 'user.txt'
New-Item -ItemType Directory -Path $bridge | Out-Null
Set-Content -LiteralPath $helper -Value 'retired bridge binary'
Set-Content -LiteralPath $config -Value 'retired bridge credential'
Set-Content -LiteralPath $keep -Value 'user file'
$run = 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Run'
if (!(Test-Path -LiteralPath $run)) { New-Item -Path $run | Out-Null }
Set-ItemProperty -LiteralPath $run -Name 'MyceliumHostBridge' -Value ('"' + $helper + '" serve')
Set-ItemProperty -LiteralPath $run -Name 'MyceliumHostBridgeTestUnrelated' -Value 'unrelated startup entry'
$taskName = 'MyceliumHostBridge-Setup'
$taskArgs = '-NoProfile -ExecutionPolicy Bypass -File "' + $env:RUNNER_TEMP +
    '\Setup.ps1" -Action Install -Receipt "' + $env:RUNNER_TEMP + '\receipt.json" -TaskName ' + $taskName
$taskAction = New-ScheduledTaskAction -Execute (Join-Path $env:SystemRoot 'System32/WindowsPowerShell/v1.0/powershell.exe') -Argument $taskArgs
Register-ScheduledTask -TaskName $taskName -Action $taskAction -User (whoami.exe) | Out-Null

Install-Msi '/i' $Msi 'upgrade'
Assert-Install $Version
if ((Get-LocalUser -Name $user).SID -ne $runner.SID) { throw 'Upgrade replaced the native runner account' }
foreach ($file in @($helper, $config)) {
    if (Test-Path -LiteralPath $file) { throw 'Upgrade left a retired host bridge file' }
}
if (Get-ItemProperty -LiteralPath $run -Name 'MyceliumHostBridge' -ErrorAction SilentlyContinue) {
    throw 'Upgrade left the retired host bridge startup entry'
}
if (Get-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue) {
    throw 'Upgrade left the retired host bridge setup task'
}
if ((Get-Content -LiteralPath $keep) -ne 'user file' -or
    (Get-ItemPropertyValue -LiteralPath $run -Name 'MyceliumHostBridgeTestUnrelated') -ne 'unrelated startup entry') {
    throw 'Upgrade modified an unrelated file or startup entry'
}
# What Finish launches starts and stays up.
$app = Start-Process -FilePath (Join-Path $install 'Mycelium.exe') -PassThru
Start-Sleep -Seconds 5
if ($app.HasExited) { throw "The installed app exited at launch with $($app.ExitCode)" }
$app | Stop-Process -Force
$app.WaitForExit()
Install-Msi '/x' $Msi 'uninstall'
if (Get-LocalUser -Name $user -ErrorAction SilentlyContinue) { throw 'Uninstall left the native runner account' }
if (Test-Path -LiteralPath $key) { throw 'Uninstall left the native runner credentials' }
if (Test-Path -LiteralPath $install) { throw 'The uninstall left the installed binaries' }
if (Test-Path -LiteralPath (Join-Path ([Environment]::GetFolderPath('CommonPrograms')) 'Mycelium.lnk')) {
    throw 'The uninstall left a Start menu shortcut'
}
if ((Get-Content -LiteralPath $marker) -ne 'retained worker data') { throw 'Worker data was modified' }
if ((Get-AuthenticodeSignature -FilePath $Msi).Status -ne 'NotSigned') {
    throw 'Expected the unsigned release build'
}
Write-Host 'MSI install, upgrade, and uninstall passed.'
