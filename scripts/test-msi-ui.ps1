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

Add-Type @"
using System.Runtime.InteropServices;
public static class Mouse {
    [DllImport("user32.dll")] public static extern bool SetCursorPos(int x, int y);
    [DllImport("user32.dll")] public static extern void mouse_event(uint flags, uint x, uint y, uint data, System.UIntPtr extra);
    public static void Click(int x, int y) { SetCursorPos(x, y); mouse_event(2, 0, 0, 0, System.UIntPtr.Zero); mouse_event(4, 0, 0, 0, System.UIntPtr.Zero); }
}
"@

# Windows Installer's dialog controls don't all expose UI Automation
# patterns, so controls are found by name and clicked where they are.
function Find-Control($Window, [string] $Name, [int] $Seconds = 600) {
    $cond = New-Object Windows.Automation.PropertyCondition([Windows.Automation.AutomationElement]::NameProperty, $Name)
    $deadline = (Get-Date).AddSeconds($Seconds)
    while ((Get-Date) -lt $deadline) {
        $c = $Window.FindFirst($scope::Descendants, $cond)
        if ($c -and $c.Current.IsEnabled -and !$c.Current.IsOffscreen) { return $c }
        Start-Sleep -Milliseconds 250
    }
    $Window.FindAll($scope::Descendants, [Windows.Automation.Condition]::TrueCondition) | ForEach-Object {
        "{0} | {1} | enabled={2}" -f $_.Current.Name, $_.Current.ControlType.ProgrammaticName, $_.Current.IsEnabled
    } | Write-Host
    throw "No enabled control '$Name' within $Seconds s"
}

function Press($Control) {
    $r = $Control.Current.BoundingRectangle
    [Mouse]::Click([int]($r.X + $r.Width / 2), [int]($r.Y + $r.Height / 2))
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
$msiexec = Start-Process msiexec.exe -PassThru -ArgumentList @('/i', "`"$((Resolve-Path $Msi).ProviderPath)`"", '/l*v', "`"$log`"")
$setup = Find-Window 'Mycelium Setup'
Snap $setup '1-welcome'
Press (Find-Control $setup 'Next' 30)
Press (Find-Control $setup 'Install' 30)
$finish = Find-Control $setup 'Finish'
# The box is ticked by default: Finish below is pressed without touching it,
# and the test passes only if the app then starts.
Find-Control $setup 'Launch Mycelium' 5 | Out-Null
Snap $setup '2-finish'
Press $finish
$msiexec.WaitForExit(60000) | Out-Null
$deadline = (Get-Date).AddSeconds(30)
while (!($app = Get-Process -Name Mycelium -ErrorAction SilentlyContinue) -and (Get-Date) -lt $deadline) {
    Start-Sleep -Milliseconds 250
}
if (!$app) { Get-Content -LiteralPath $log -Tail 60; throw 'Finish did not launch Mycelium' }
try {
    $window = Find-Window 'Mycelium' 30
    Start-Sleep -Seconds 2
    Snap $window '3-app'
}
finally {
    $app | Stop-Process -Force
    $process = Start-Process msiexec.exe -Wait -PassThru -ArgumentList @('/x', "`"$((Resolve-Path $Msi).ProviderPath)`"", '/quiet', '/norestart')
    if ($process.ExitCode -ne 0) { throw "Uninstall after the UI test exited $($process.ExitCode)" }
}
Write-Host 'The installer finished on its finish page and launched Mycelium.'
