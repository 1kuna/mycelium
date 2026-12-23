# Update the installed app as its owner would: press Update, get the installer
# this commit built, and find the app open again. A damaged download comes first.
param(
    [Parameter(Mandatory)][string] $Msi,
    [Parameter(Mandatory)][string] $Version
)
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Add-Type -AssemblyName UIAutomationClient, UIAutomationTypes
$work = Join-Path $env:RUNNER_TEMP 'mycelium-update'
$site = Join-Path $work 'site'
New-Item -ItemType Directory -Force -Path $site | Out-Null
$exe = Join-Path $env:ProgramFiles 'Mycelium\Mycelium.exe'
$feed = 'http://localhost:8479'

function Install-Quietly([string] $Action, [string] $Path) {
    $p = Start-Process msiexec.exe -ArgumentList @($Action, "`"$Path`"", '/quiet', '/norestart') -PassThru
    if (!$p.WaitForExit(90000) -or $p.ExitCode -ne 0) { throw "msiexec $Action failed: $($p.ExitCode)" }
}
function Installed-Version { (Get-Item -LiteralPath $exe).VersionInfo.ProductVersion }
function Wait-For([string] $What, [int] $Seconds, [scriptblock] $Check) {
    $until = (Get-Date).AddSeconds($Seconds)
    while ((Get-Date) -lt $until) {
        $value = & $Check
        if ($value) { return $value }
        Start-Sleep -Milliseconds 500
    }
    throw "Timed out waiting for $What"
}
function Find-Element([string] $Id) {
    $mine = [Windows.Automation.PropertyCondition]::new([Windows.Automation.AutomationElement]::NameProperty, 'Mycelium')
    $named = [Windows.Automation.PropertyCondition]::new([Windows.Automation.AutomationElement]::AutomationIdProperty, $Id)
    $window = [Windows.Automation.AutomationElement]::RootElement.FindFirst('Children', $mine)
    if ($window) { $window.FindFirst('Descendants', $named) }
}
function Publish-Update([string] $Source, [bool] $Damaged) {
    $file = Join-Path $site 'Mycelium.msi'
    Copy-Item -LiteralPath $Source -Destination $file -Force
    openssl pkeyutl -sign -rawin -inkey $pem -in $file -out "$work/sig"
    $signature = [Convert]::ToBase64String([IO.File]::ReadAllBytes("$work/sig"))
    if ($Damaged) {
        $stream = [IO.File]::Open($file, 'Open', 'ReadWrite')
        $null = $stream.Seek(1000000, 'Begin'); $byte = $stream.ReadByte()
        $null = $stream.Seek(1000000, 'Begin'); $stream.WriteByte($byte -bxor 1); $stream.Dispose()
    }
    @"
<?xml version="1.0" encoding="utf-8"?>
<rss version="2.0" xmlns:sparkle="http://www.andymatuschak.org/xml-namespaces/sparkle"><channel><title>Mycelium</title><item>
<title>$Version</title><sparkle:version>$newNumber</sparkle:version><description>Test change</description>
<enclosure url="$feed/Mycelium.msi" length="$((Get-Item $file).Length)" type="application/octet-stream" sparkle:os="windows" sparkle:version="$newNumber" sparkle:edSignature="$signature" />
</item></channel></rss>
"@ | Set-Content -LiteralPath (Join-Path $site 'appcast-windows.xml') -Encoding utf8
}

$pem = "$work/key.pem"
openssl genpkey -algorithm ed25519 -out $pem
openssl pkey -in $pem -pubout -outform DER -out "$work/key.der"
$der = [IO.File]::ReadAllBytes("$work/key.der")
$key = [Convert]::ToBase64String($der[($der.Length - 32)..($der.Length - 1)])
$old = "$work/old.msi"
$oldVersion = (& "$PSScriptRoot/build-personal-windows.ps1" -Output $old -TestUpdateKey $key -TestUpdateFeed "$feed/appcast-windows.xml" |
    Tee-Object -Variable built)[-1]
$at = [DateTime]::ParseExact($Version.Substring(5, 14), 'yyyyMMddHHmmss', $null)
$newNumber = '{0}.{1}.{2}' -f ($at.Year - 2000), $at.Month, ($at.Day * 1440 + $at.Hour * 60 + $at.Minute)

$web = Start-Process python -ArgumentList @('-m', 'http.server', '8479', '--bind', 'localhost', '--directory', "`"$site`"") -PassThru -WindowStyle Hidden
try {
    Publish-Update $Msi $true
    Install-Quietly '/i' $old
    if ((Installed-Version) -ne $oldVersion) { throw "Expected $oldVersion, found $(Installed-Version)" }
    $app = Start-Process $exe -PassThru
    Wait-For 'the damaged download to be refused' 60 {
        $title = Find-Element 'UpdateTitle'
        $title -and $title.Current.Name -eq "The update didn't install"
    } | Out-Null
    if ((Installed-Version) -ne $oldVersion -or $app.HasExited) { throw 'A damaged download disturbed the installed app' }
    Write-Host 'Damaged download refused; the old version is still running'
    $app.Kill($true); $app.WaitForExit()

    Publish-Update $Msi $false
    $app = Start-Process $exe -PassThru
    $button = Wait-For 'the Update button' 60 {
        $b = Find-Element 'UpdateButton'
        if ($b -and !$b.Current.IsOffscreen -and $b.Current.IsEnabled) { $b }
    }
    $clock = [Diagnostics.Stopwatch]::StartNew()
    $button.GetCurrentPattern([Windows.Automation.InvokePattern]::Pattern).Invoke()
    $again = Wait-For 'the new version to open' 120 {
        Get-CimInstance Win32_Process -Filter "Name = 'Mycelium.exe'" | Where-Object {
            $_.ProcessId -ne $app.Id -and $_.CommandLine -match "--after-update $([regex]::Escape($newNumber))" }
    }
    if ((Installed-Version) -ne $Version) { throw "Expected $Version, found $(Installed-Version)" }
    Write-Host "Updated $oldVersion to $Version and reopened in $([int]$clock.Elapsed.TotalSeconds) s"
    Stop-Process -Id $again.ProcessId -Force
} finally {
    Get-Process Mycelium, myce -ErrorAction SilentlyContinue | Where-Object Path -like "$env:ProgramFiles\Mycelium\*" | Stop-Process -Force
    $web.Kill()
}
Start-Sleep -Seconds 1
Install-Quietly '/x' $Msi
