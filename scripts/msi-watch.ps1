param($Dir, $Id)
$token = Get-Content "$Dir/token" -Raw
$progress = "$Dir/progress"
function Send($name, $text) {
    $body = @{ message = "$Id $name"; branch = 't3/msi-stall-evidence'; content = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($text)) } | ConvertTo-Json
    foreach ($i in 1..6) {
        try {
            Invoke-RestMethod -Method Put -TimeoutSec 20 -Headers @{ Authorization = "Bearer $token" } -Body $body `
                -Uri "https://api.github.com/repos/1kuna/mycelium/contents/$Id/$name.txt" | Out-Null
            return
        } catch { "$(Get-Date -f o) send failed: $_" | Add-Content "$Dir/watch.log"; Start-Sleep (Get-Random -Min 2 -Max 8) }
    }
}
Send 'armed' "watching $(Get-Date -f o)"
while ($true) {
    Start-Sleep 2
    if (Test-Path "$Dir/done") { Send 'done' (Get-Content $progress -Raw); exit }
    $age = ((Get-Date) - (Get-Item $progress).LastWriteTime).TotalSeconds
    if ($age -lt 40) { continue }
    $r = [Text.StringBuilder]::new()
    function Add($t, $v) { [void]$r.AppendLine("== $t"); [void]$r.AppendLine(($v | Out-String -Width 220)) }
    Add 'stalled' "age $age at $(Get-Date -f o)"
    Add 'progress' (Get-Content $progress -Tail 8)
    $all = Get-CimInstance Win32_Process -OperationTimeoutSec 20
    Add 'processes' ($all | Sort-Object CreationDate | Select-Object -Last 60 | ForEach-Object { "$($_.ProcessId) <- $($_.ParentProcessId) $($_.CreationDate.ToString('HH:mm:ss')) $($_.Name) $($_.CommandLine)" })
    Send 'stall-1' $r.ToString()
    foreach ($p in $all | Where-Object Name -match '^(pwsh|Runner\.(Worker|Listener))') {
        if ($p.ProcessId -eq $PID) { continue }
        Add "threads $($p.Name) $($p.ProcessId)" (Get-Process -Id $p.ProcessId | ForEach-Object Threads | Group-Object ThreadState, WaitReason | ForEach-Object { "$($_.Count) $($_.Name)" })
        $j = Start-Process "$Dir/tools/dotnet-stack.exe" "report -p $($p.ProcessId)" -PassThru -WindowStyle Hidden -RedirectStandardOutput "$Dir/stack.txt"
        if (!$j.WaitForExit(20000)) { $j.Kill() }
        Add "stack $($p.Name) $($p.ProcessId)" (Get-Content "$Dir/stack.txt")
    }
    Send 'stall-2' $r.ToString()
    foreach ($f in Get-ChildItem "$Dir/*.log") { Add $f.Name (Get-Content $f -Tail 40) }
    $diag = $all | Where-Object Name -eq 'Runner.Listener.exe' | Select-Object -First 1 | ForEach-Object { Join-Path (Split-Path (Split-Path $_.ExecutablePath)) '_diag' }
    foreach ($f in Get-ChildItem "$diag/*.log" -ErrorAction SilentlyContinue | Sort-Object LastWriteTime | Select-Object -Last 2) { Add $f.Name (Get-Content $f -Tail 40) }
    Add 'events' (Get-WinEvent -FilterHashtable @{ LogName = 'System', 'Application'; StartTime = (Get-Date).AddMinutes(-3) } -ErrorAction SilentlyContinue | ForEach-Object { "$($_.TimeCreated.ToString('HH:mm:ss')) $($_.ProviderName) $($_.Id) $(($_.Message -split "`n")[0])" })
    Send 'stall-3' $r.ToString()
    Start-Sleep 100
    Add 'later progress' (Get-Content $progress -Tail 5)
    Send 'stall-4' $r.ToString()
    exit
}
