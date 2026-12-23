param(
    [Parameter(Mandatory)][string] $Msi,
    [Parameter(Mandatory)][string] $PreviousMsi,
    [Parameter(Mandatory)][string] $PreviousVersion,
    [Parameter(Mandatory)][string] $Version,
    [ValidateSet('All', 'Install', 'Upgrade', 'Uninstall')][string] $Phase = 'All'
)
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
$install = Join-Path $env:ProgramFiles 'Mycelium'
$worker = Join-Path $install 'myce.exe'
$key = 'HKLM:\SOFTWARE\MyceliumWindowsRunner'
$marker = Join-Path $env:LOCALAPPDATA 'Mycelium/worker/installer-test-marker'
$fixturePath = Join-Path $env:RUNNER_TEMP 'mycelium-msi-qualification.json'

function Invoke-QualificationProcess(
    [string] $Executable, [string[]] $Arguments, [string] $Name, [int] $TimeoutSeconds, [string] $OutputFile
) {
    $options = @{ FilePath = $Executable; ArgumentList = $Arguments; NoNewWindow = $true; PassThru = $true }
    if ($OutputFile) { $options.RedirectStandardOutput = $OutputFile }
    $process = Start-Process @options
    try {
        # Wait on the process, since Start-Process -Wait also waits on descendants.
        if (!$process.WaitForExit($TimeoutSeconds * 1000)) {
            Stop-Process -InputObject $process -Force -ErrorAction SilentlyContinue
            throw "$Name did not exit within $TimeoutSeconds seconds"
        }
        if ($process.ExitCode -ne 0) {
            throw "$Name exited $($process.ExitCode)"
        }
    } finally {
        $process.Dispose()
    }
}

function Install-Msi([string] $Action, [string] $Path, [string] $Transaction) {
    $Path = (Resolve-Path -LiteralPath $Path).ProviderPath
    $log = Join-Path $env:RUNNER_TEMP "mycelium-$Transaction.log"
    Write-Host "MSI $Transaction starting"
    try {
        Invoke-QualificationProcess msiexec.exe @(
            $Action, "`"$Path`"", '/quiet', '/norestart', '/l*v', "`"$log`""
        ) "MSI $Transaction" 90
        Write-Host "MSI $Transaction completed"
    } catch {
        if (Test-Path -LiteralPath $log) { Get-Content -LiteralPath $log -Tail 80 | Write-Host }
        throw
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
    Invoke-QualificationProcess $worker @('version', '--expect-os', 'windows', '--expect-arch', 'amd64', '--expect-version', $Version) 'Installed worker version check' 15
    $status = Join-Path $env:RUNNER_TEMP 'mycelium-msi-worker-status.txt'
    Invoke-QualificationProcess $worker @('_personal-windows', 'status') 'Installed worker status check' 15 $status
    if (([string](Get-Content -LiteralPath $status -Raw)).Trim() -ne 'setup') {
        throw 'An unconfigured installation must start Off and ask for an invite.'
    }
}

if ($Phase -in 'All', 'Install') {
    # The finish page, read from the built MSI (decompiled by WiX's dark): a
    # "Launch Mycelium" box ticked by default, and Finish running the launch
    # action for the installed app while it is ticked.
    $wix = Join-Path ${env:ProgramFiles(x86)} 'WiX Toolset v3.14\bin'
    if ($env:WIX) { $wix = Join-Path $env:WIX 'bin' }
    $source = Join-Path $env:RUNNER_TEMP 'mycelium-msi.wxs'
    Write-Host 'Inspecting the built MSI finish page'
    $msiPath = (Resolve-Path -LiteralPath $Msi).ProviderPath
    Invoke-QualificationProcess (Join-Path $wix 'dark.exe') @('-nologo', "`"$msiPath`"", '-o', "`"$source`"") 'WiX finish page inspection' 30
    function Msi-Nodes([string] $XPath) { @(Select-Xml -LiteralPath $source -XPath $XPath | ForEach-Object Node) }
    function Msi-Property([string] $Name) {
        $p = @(Msi-Nodes "//*[local-name()='Property' and @Id='$Name']")
        if ($p.Count -ne 1) { throw "The MSI has no $Name property" }
        return $p[0].GetAttribute('Value')
    }
    try {
        if ((Msi-Property 'WIXUI_EXITDIALOGOPTIONALCHECKBOXTEXT') -ne 'Launch Mycelium') { throw 'The finish page does not offer Launch Mycelium' }
        if ((Msi-Property 'WIXUI_EXITDIALOGOPTIONALCHECKBOX') -ne '1') { throw 'Launch Mycelium is not ticked by default' }
        # dark leaves out WixUI's ControlEvent rows, so the Finish link is read from the installer source.
        $finish = @(Select-Xml -LiteralPath (Join-Path $PSScriptRoot '..\apps\windows-tray\Installer.wxs') `
            -XPath "//*[local-name()='Publish' and @Dialog='ExitDialog' and @Control='Finish' and @Event='DoAction' and @Value='LaunchMycelium']" | ForEach-Object Node)
        if ($finish.Count -ne 1 -or $finish[0].InnerText -notmatch 'WIXUI_EXITDIALOGOPTIONALCHECKBOX\s*=\s*1') { throw 'Finish does not run the launch action while the box is ticked' }
        if (@(Msi-Nodes "//*[local-name()='CustomAction' and @Id='LaunchMycelium' and @DllEntry='WixShellExec']").Count -ne 1) { throw 'The launch action is not a shell launch' }
        if ((Msi-Property 'WixShellExecTarget') -ne '[#Tray]') { throw 'The launch action does not target the installed app' }
        if (@(Msi-Nodes "//*[local-name()='File' and @Id='Tray' and @Name='Mycelium.exe']").Count -ne 1) { throw 'The launch target is not Mycelium.exe' }
    } catch {
        Msi-Nodes ("//*[local-name()='Property' and (starts-with(@Id,'WIXUI_EXITDIALOG') or @Id='WixShellExecTarget')] | //*[@Value='LaunchMycelium'] | " +
            "//*[local-name()='CustomAction' and @Id='LaunchMycelium'] | //*[local-name()='File' and @Id='Tray']") | ForEach-Object OuterXml | Write-Host
        throw
    }

    Install-Msi '/i' $PreviousMsi 'install'
    Assert-Install $PreviousVersion
    $user = Get-ItemPropertyValue -LiteralPath $key -Name User
    $runner = Get-LocalUser -Name $user
    $manager = Get-LocalGroup -SID 'S-1-5-32-544'
    if (Get-LocalGroupMember -Group $manager | Where-Object SID -eq $runner.SID) {
        throw 'The native runner account is an administrator.'
    }
    Set-Content -LiteralPath $marker -Value 'retained worker data'
    [pscustomobject]@{ User = $user; Sid = $runner.SID.Value } |
        ConvertTo-Json -Compress | Set-Content -LiteralPath $fixturePath
}

if ($Phase -in 'All', 'Upgrade') {
    $fixture = Get-Content -LiteralPath $fixturePath -Raw | ConvertFrom-Json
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
    if ((Get-LocalUser -Name $fixture.User).SID.Value -ne $fixture.Sid) { throw 'Upgrade replaced the native runner account' }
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
    Write-Host 'Checking installed app launch'
    $app = Start-Process -FilePath (Join-Path $install 'Mycelium.exe') -PassThru
    try {
        Start-Sleep -Seconds 5
        if ($app.HasExited) { throw "The installed app exited at launch with $($app.ExitCode)" }
    } finally {
        # The fresh tray starts a myce discovery process. End that fixture
        # along with its tray so it cannot hold the executable across MSI removal.
        if (!$app.HasExited) { $app.Kill($true) }
        if (!$app.WaitForExit(10000)) { throw 'The installed app did not stop within 10 seconds' }
        $app.Dispose()
    }
}

if ($Phase -in 'All', 'Uninstall') {
    $fixture = Get-Content -LiteralPath $fixturePath -Raw | ConvertFrom-Json
    if (Get-Process -Name myce -ErrorAction SilentlyContinue | Where-Object Path -eq $worker) {
        throw 'The installed worker from the app launch is still running before MSI removal.'
    }
    Install-Msi '/x' $Msi 'uninstall'
    Write-Host 'Checking the removed runner account, binaries, shortcut, and retained worker data'
    if (Get-LocalUser -Name $fixture.User -ErrorAction SilentlyContinue) { throw 'Uninstall left the native runner account' }
    if (Test-Path -LiteralPath $key) { throw 'Uninstall left the native runner credentials' }
    if (Test-Path -LiteralPath $install) { throw 'The uninstall left the installed binaries' }
    if (Test-Path -LiteralPath (Join-Path ([Environment]::GetFolderPath('CommonPrograms')) 'Mycelium.lnk')) {
        throw 'The uninstall left a Start menu shortcut'
    }
    if ((Get-Content -LiteralPath $marker) -ne 'retained worker data') { throw 'Worker data was modified' }
    Write-Host 'Checking the installer signature status'
    if ((Get-AuthenticodeSignature -FilePath $Msi).Status -ne 'NotSigned') {
        throw 'Expected the unsigned release build'
    }
    Write-Host 'MSI install, upgrade, and uninstall passed.'
}
