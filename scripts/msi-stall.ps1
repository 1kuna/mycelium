$ErrorActionPreference = 'Stop'
$dir = Join-Path $env:RUNNER_TEMP 'watch'; mkdir $dir | Out-Null
$progress = "$dir/progress"
function Say($t) { "$(Get-Date -f HH:mm:ss.fff) $t" | Tee-Object -Append $progress | Write-Host }
[IO.File]::WriteAllText("$dir/token", $env:TOKEN)
Say 'start'
$ip = [Net.Dns]::GetHostAddresses('api.github.com')[0].ToString()
# Outside this console and the runner's process tree.
$w = Invoke-CimMethod Win32_Process -MethodName Create -Arguments @{ CommandLine = "`"$((Get-Process -Id $PID).Path)`" -NoProfile -File `"$PSScriptRoot\msi-watch.ps1`" $dir $env:ID $ip" }
Say "watchdog $($w.ProcessId)"
$worker = Join-Path $env:ProgramFiles 'Mycelium/myce.exe'
function Msi($action, $name, $i) {
    Say "$i $name start"
    $o = @{ FilePath = 'msiexec.exe'; ArgumentList = @($action, "`"$PWD\msis\$name.msi`"", '/quiet', '/norestart', '/l*v', "`"$dir\$name$($action.Trim('/')).log`""); PassThru = $true }
    if ($env:MODE -ne 'ownconsole') { $o.NoNewWindow = $true }
    $p = Start-Process @o
    if (!$p.WaitForExit(90000)) { Say "$i $name wait expired"; throw 'msiexec' }
    Say "$i $name exit $($p.ExitCode)"
    if ($p.ExitCode) { throw "msiexec $($p.ExitCode)" }
}
Msi '/i' 'new' 0
foreach ($i in 1..30) {
    Say "$i begin"
    switch ($env:MODE) {
        'app' {
            $app = Start-Process (Join-Path $env:ProgramFiles 'Mycelium/Mycelium.exe') -PassThru
            Start-Sleep 5
            $app.Kill($true); [void]$app.WaitForExit(10000); $app.Dispose()
        }
        'discover' { Say "$i $(& $worker _personal-windows discover)" }
        'discoverkill' {
            $p = Start-Process $worker '_personal-windows discover' -PassThru -NoNewWindow
            Start-Sleep 1; $p.Kill()
        }
        'status' { Say "$i $(& $worker _personal-windows status)"; Start-Sleep 3 }
    }
    Say "$i end"
    Start-Sleep 3
}
[IO.File]::WriteAllText("$dir/done", "1")
Start-Sleep 20
