param(
    [Parameter(Mandatory)][string] $Msi,
    [Parameter(Mandatory)][string] $PreviousMsi,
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

Install-Msi '/i' $PreviousMsi 'install'
Assert-Install 'windows-msi-fixture'
$key = 'HKLM:\SOFTWARE\MyceliumWindowsRunner'
$user = Get-ItemPropertyValue -LiteralPath $key -Name User
$runner = Get-LocalUser -Name $user
$manager = Get-LocalGroup -SID 'S-1-5-32-544'
if (Get-LocalGroupMember -Group $manager | Where-Object SID -eq $runner.SID) {
    throw 'The native runner account is an administrator.'
}
$marker = Join-Path $env:LOCALAPPDATA 'Mycelium/worker/installer-test-marker'
Set-Content -LiteralPath $marker -Value 'retained worker data'
Install-Msi '/i' $Msi 'upgrade'
Assert-Install $Version
if ((Get-LocalUser -Name $user).SID -ne $runner.SID) { throw 'Upgrade replaced the native runner account' }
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
