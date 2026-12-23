param(
    [Parameter(Mandatory)][string] $Output,
    [string] $CertThumbprint,
    # An older copy for the update test, which takes updates only from this key and feed.
    [string] $TestUpdateKey,
    [string] $TestUpdateFeed
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
$project = Join-Path $PSScriptRoot '../apps/windows-tray'
$stage = Join-Path ([System.IO.Path]::GetTempPath()) ('myce-windows-' + [guid]::NewGuid().ToString('N'))
$outputPath = [System.IO.Path]::GetFullPath($Output)
$wix = Join-Path ${env:ProgramFiles(x86)} 'WiX Toolset v3.14\bin'
if ($env:WIX) { $wix = Join-Path $env:WIX 'bin' }

function Sign-Artifact([string] $Path) {
    if (!$CertThumbprint) { return }
    $sdk = Join-Path ${env:ProgramFiles(x86)} 'Windows Kits\10\bin'
    $signer = Get-ChildItem "$sdk\*\x64\signtool.exe" | Sort-Object FullName -Descending | Select-Object -First 1
    if (!$signer) { throw 'Install the Windows SDK to sign the MSI.' }
    & $signer.FullName sign /sha1 $CertThumbprint /fd SHA256 /tr https://timestamp.digicert.com /td SHA256 $Path
    & $signer.FullName verify /pa $Path
}

Push-Location (Join-Path $PSScriptRoot '..')
try {
    # The version the fleet deploy gives this commit (v7-deploy.py). Windows
    # replaces an installed copy only when the installer's own number grows:
    # year.month.minute of the month.
    $commit = git rev-parse HEAD
    $at = [DateTimeOffset]::FromUnixTimeSeconds([long](git show -s --format=%ct HEAD)).UtcDateTime
    if ($TestUpdateKey) { $at = $at.AddMinutes(-1) }
    $version = 'v7.0.{0:yyyyMMddHHmmss}-g{1}' -f $at, $commit.Substring(0, 9)
    $installerVersion = '{0}.{1}.{2}' -f ($at.Year - 2000), $at.Month, ($at.Day * 1440 + $at.Hour * 60 + $at.Minute)
    New-Item -ItemType Directory -Path (Join-Path $stage 'payload') | Out-Null
    $payload = Join-Path $stage 'payload'
    # An empty property here would erase the real key.
    $test = @()
    if ($TestUpdateKey) { $test = "-p:UpdateKey=$TestUpdateKey", "-p:UpdateFeed=$TestUpdateFeed" }
    Write-Host 'Publishing the Windows tray app'
    dotnet publish (Join-Path $project 'Mycelium.Windows.csproj') -c Release -r win-x64 --self-contained `
        -p:Version=$installerVersion -p:InformationalVersion=$version -p:PublishSingleFile=true -p:IncludeNativeLibrariesForSelfExtract=true -p:DebugType=none `
        @test `
        --artifacts-path (Join-Path $stage 'obj') -o $payload
    $env:GOOS = 'windows'
    $env:GOARCH = 'amd64'
    $env:CGO_ENABLED = '0'
    $env:GOWORK = 'off'
    $worker = Join-Path $payload 'myce.exe'
    Write-Host 'Building the Windows worker payload'
    go build -trimpath -ldflags "-X main.version=$version" -o $worker ./v7/cmd
    $env:GOOS = 'linux'
    Write-Host 'Building the Linux worker payload'
    go build -trimpath -ldflags "-X main.version=$version" -o (Join-Path $payload 'myce-linux-amd64') ./v7/cmd
    Sign-Artifact (Join-Path $payload 'Mycelium.exe')
    Sign-Artifact $worker
    $object = Join-Path $stage 'Mycelium.wixobj'
    Write-Host 'Linking the Windows MSI'
    & (Join-Path $wix 'candle.exe') -nologo -ext WixUIExtension -ext WixUtilExtension `
        "-dStage=$payload" "-dProductVersion=$installerVersion" `
        -out $object (Join-Path $project 'Installer.wxs')
    New-Item -ItemType Directory -Force -Path (Split-Path -Parent $outputPath) | Out-Null
    & (Join-Path $wix 'light.exe') -nologo -ext WixUIExtension -ext WixUtilExtension -cultures:en-us `
        -out $outputPath $object
    Sign-Artifact $outputPath
    Get-FileHash -Algorithm SHA256 $outputPath | Out-Host
    $version
}
finally {
    Pop-Location
    if (Test-Path -LiteralPath $stage) { Remove-Item -LiteralPath $stage -Recurse -Force }
}
