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

function Find-Control($Window, [string] $Name, [int] $Seconds = 600, $Type = [Windows.Automation.ControlType]::Button) {
    $cond = New-Object Windows.Automation.AndCondition(
        (New-Object Windows.Automation.PropertyCondition([Windows.Automation.AutomationElement]::NameProperty, $Name)),
        (New-Object Windows.Automation.PropertyCondition([Windows.Automation.AutomationElement]::ControlTypeProperty, $Type)))
    $deadline = (Get-Date).AddSeconds($Seconds)
    while ((Get-Date) -lt $deadline) {
        $c = $Window.FindFirst($scope::Descendants, $cond)
        if ($c -and $c.Current.IsEnabled) { return $c }
        Start-Sleep -Milliseconds 250
    }
    throw "No enabled control '$Name' within $Seconds s"
}

function Press($Control) {
    $Control.GetCurrentPattern([Windows.Automation.InvokePattern]::Pattern).Invoke()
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
$launch = Find-Control $setup 'Launch Mycelium' 5 ([Windows.Automation.ControlType]::CheckBox)
$toggle = $launch.GetCurrentPattern([Windows.Automation.TogglePattern]::Pattern)
if ($toggle.Current.ToggleState -ne [Windows.Automation.ToggleState]::On) { throw 'Launch Mycelium is not ticked by default' }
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
