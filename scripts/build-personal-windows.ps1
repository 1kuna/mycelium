param(
    [Parameter(Mandatory)][string] $Output,
    [Parameter(Mandatory)][string] $Version,
    [Parameter(Mandatory)][ValidatePattern('^\d+\.\d+\.\d+$')][string] $InstallerVersion,
    [string] $CertThumbprint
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
    New-Item -ItemType Directory -Path (Join-Path $stage 'payload') | Out-Null
    $payload = Join-Path $stage 'payload'
    $icons = Join-Path $stage 'icons'
    python scripts/build-icons.py windows --out $icons
    Add-Type -AssemblyName System.Drawing
    foreach ($art in 'installer-dialog', 'installer-banner') {
        $image = [System.Drawing.Image]::FromFile((Join-Path $icons "$art.png"))
        $image.Save((Join-Path $icons "$art.bmp"), [System.Drawing.Imaging.ImageFormat]::Bmp)
        $image.Dispose()
    }
    dotnet publish (Join-Path $project 'Mycelium.Windows.csproj') -c Release -r win-x64 --self-contained `
        -p:PublishSingleFile=true -p:IncludeNativeLibrariesForSelfExtract=true -p:DebugType=none "-p:IconDir=$icons" `
        --artifacts-path (Join-Path $stage 'obj') -o $payload
    $env:GOOS = 'windows'
    $env:GOARCH = 'amd64'
    $env:CGO_ENABLED = '0'
    $env:GOWORK = 'off'
    $worker = Join-Path $payload 'myce.exe'
    go build -trimpath -ldflags "-X main.version=$Version" -o $worker ./v7/cmd
    $env:GOOS = 'linux'
    go build -trimpath -ldflags "-X main.version=$Version" -o (Join-Path $payload 'myce-linux-amd64') ./v7/cmd
    Sign-Artifact (Join-Path $payload 'Mycelium.exe')
    Sign-Artifact $worker
    $object = Join-Path $stage 'Mycelium.wixobj'
    & (Join-Path $wix 'candle.exe') -nologo -ext WixUIExtension -ext WixUtilExtension `
        "-dStage=$payload" "-dIcons=$icons" "-dProductVersion=$InstallerVersion" `
        -out $object (Join-Path $project 'Installer.wxs')
    New-Item -ItemType Directory -Force -Path (Split-Path -Parent $outputPath) | Out-Null
    & (Join-Path $wix 'light.exe') -nologo -ext WixUIExtension -ext WixUtilExtension -cultures:en-us `
        -out $outputPath $object
    Sign-Artifact $outputPath
    Get-FileHash -Algorithm SHA256 $outputPath
}
finally {
    Pop-Location
    if (Test-Path -LiteralPath $stage) { Remove-Item -LiteralPath $stage -Recurse -Force }
}
