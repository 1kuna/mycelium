$ErrorActionPreference = 'Stop'
$dir = Join-Path $env:RUNNER_TEMP 'watch'; mkdir $dir | Out-Null
$progress = "$dir/progress"
function Say($t) { "$(Get-Date -f HH:mm:ss.fff) $t" | Tee-Object -Append $progress | Write-Host }
dotnet tool install dotnet-stack --tool-path "$dir/tools" | Out-Null
[IO.File]::WriteAllText("$dir/token", $env:TOKEN)
Say 'start'
# Outside this console and the runner's process tree.
$w = Invoke-CimMethod Win32_Process -MethodName Create -Arguments @{ CommandLine = "`"$((Get-Process -Id $PID).Path)`" -NoProfile -File `"$PSScriptRoot\msi-watch.ps1`" $dir $env:ID" }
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
foreach ($i in 1..18) {
    Msi '/i' 'previous' $i
    Msi '/i' 'new' $i
    if ($env:MODE -ne 'nolaunch') {
        $app = Start-Process (Join-Path $env:ProgramFiles 'Mycelium/Mycelium.exe') -PassThru
        Start-Sleep 5
        if ($i -le 2) { Get-CimInstance Win32_Process | Sort-Object CreationDate | Select-Object -Last 14 | ForEach-Object { Say "  $($_.ProcessId) <- $($_.ParentProcessId) $($_.Name) $($_.CommandLine)" } }
        Say "$i kill tree"
        $app.Kill($true); [void]$app.WaitForExit(10000); $app.Dispose()
        Say "$i killed"
    }
    if (Get-Process myce -ErrorAction SilentlyContinue | Where-Object Path -eq $worker) { Say "$i worker still running" }
    Msi '/x' 'new' $i
}
[IO.File]::WriteAllText("$dir/done", "1")
Start-Sleep 12
