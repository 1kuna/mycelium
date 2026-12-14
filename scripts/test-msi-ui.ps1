param(
    [Parameter(Mandatory)][string] $Msi,
    [Parameter(Mandatory)][string] $Screenshots
)
# Walks the installer the way a person does: Next, Install, the finish page
# with "Launch Mycelium" ticked, Finish. Passes only when the app starts.
$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName UIAutomationClient, UIAutomationTypes, System.Drawing
New-Item -ItemType Directory -Force -Path $Screenshots | Out-Null
$root = [Windows.Automation.AutomationElement]::RootElement
$scope = [Windows.Automation.TreeScope]

function Find-Window([string] $Title, [int] $Seconds = 60) {
    $cond = New-Object Windows.Automation.PropertyCondition([Windows.Automation.AutomationElement]::NameProperty, $Title)
    $deadline = (Get-Date).AddSeconds($Seconds)
    while ((Get-Date) -lt $deadline) {
        $w = $root.FindFirst($scope::Children, $cond)
        if ($w) { return $w }
        Start-Sleep -Milliseconds 250
    }
    throw "No window titled '$Title' within $Seconds s"
}

Add-Type -AssemblyName System.Windows.Forms
Add-Type @"
using System;
using System.Runtime.InteropServices;
public static class Focus {
    [DllImport("user32.dll")] public static extern bool SetForegroundWindow(IntPtr hWnd);
}
"@

# Windows Installer shows each page as a new top-level window with the same
# title, and its buttons expose no UI Automation patterns. So the test reads
# which page is open from the installer's own log (flushed per line), finds
# the current window fresh, and presses Enter for the page's default button:
# Next, Install, Finish.
function Wait-Dialog([string] $Dialog, [int] $Seconds) {
    $deadline = (Get-Date).AddSeconds($Seconds)
    while ((Get-Date) -lt $deadline) {
        if (Test-Path -LiteralPath $log) {
            $stream = [IO.File]::Open($log, 'Open', 'Read', 'ReadWrite')
            try { $text = (New-Object IO.StreamReader($stream, $true)).ReadToEnd() } finally { $stream.Dispose() }
            if ($text.Contains("$Dialog. Dialog created")) {
                Start-Sleep -Milliseconds 500 # let it paint
                return Find-Window 'Mycelium Setup' 10
            }
        }
        Start-Sleep -Milliseconds 250
    }
    throw "The installer did not show $Dialog within $Seconds s"
}

function Press-Default($Window) {
    $Window.SetFocus()
    [Focus]::SetForegroundWindow([IntPtr]$Window.Current.NativeWindowHandle) | Out-Null
    [System.Windows.Forms.SendKeys]::SendWait('{ENTER}')
}

function Snap($Element, [string] $Name) {
    $r = $Element.Current.BoundingRectangle
    $bmp = New-Object System.Drawing.Bitmap ([int]$r.Width), ([int]$r.Height)
    $g = [System.Drawing.Graphics]::FromImage($bmp)
    $g.CopyFromScreen([int]$r.X, [int]$r.Y, 0, 0, $bmp.Size)
    $bmp.Save((Join-Path $Screenshots "$Name.png"), [System.Drawing.Imaging.ImageFormat]::Png)
    $g.Dispose(); $bmp.Dispose()
}

$log = Join-Path $Screenshots 'install-ui.log'
$msiexec = Start-Process msiexec.exe -PassThru -ArgumentList @('/i', "`"$((Resolve-Path $Msi).ProviderPath)`"", '/l*v!', "`"$log`"")
$page = Wait-Dialog 'WelcomeDlg' 60
Snap $page '1-welcome'
Press-Default $page
$page = Wait-Dialog 'VerifyReadyDlg' 30
Snap $page '2-ready'
Press-Default $page
$page = Wait-Dialog 'ExitDialog' 600
Snap $page '3-finish'
# Finish is pressed without touching "Launch Mycelium": the test passes only
# if the box is ticked by default and the app then starts.
Press-Default $page
$msiexec.WaitForExit(60000) | Out-Null
$deadline = (Get-Date).AddSeconds(30)
while (!($app = Get-Process -Name Mycelium -ErrorAction SilentlyContinue) -and (Get-Date) -lt $deadline) {
    Start-Sleep -Milliseconds 250
}
if (!$app) { Get-Content -LiteralPath $log -Tail 60; throw 'Finish did not launch Mycelium' }
try {
    $window = Find-Window 'Mycelium' 30
    Start-Sleep -Seconds 2
    Snap $window '4-app'
}
finally {
    $app | Stop-Process -Force
    $process = Start-Process msiexec.exe -Wait -PassThru -ArgumentList @('/x', "`"$((Resolve-Path $Msi).ProviderPath)`"", '/quiet', '/norestart')
    if ($process.ExitCode -ne 0) { throw "Uninstall after the UI test exited $($process.ExitCode)" }
}
Write-Host 'The installer finished on its finish page and launched Mycelium.'
