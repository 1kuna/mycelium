param($Dir, $Id, $Ip)
$token = [IO.File]::ReadAllText("$Dir/token")
function Send($name, $text) {
    @{ message = "$Id $name"; branch = 't3/msi-stall-evidence'; content = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($text)) } | ConvertTo-Json | Set-Content -Path "$Dir/body.json"
    foreach ($i in 1..8) {
        $code = curl.exe -s -o NUL -w '%{http_code}' --max-time 15 --resolve "api.github.com:443:$Ip" -X PUT -H "Authorization: Bearer $token" -H 'User-Agent: ci' --data-binary "@$Dir/body.json" "https://api.github.com/repos/1kuna/mycelium/contents/$Id/$name.txt"
        if ($code -match '^20') { return }
        "$(Get-Date -f HH:mm:ss) send $name $code" | Add-Content -Path "$Dir/watch.log"; Start-Sleep (Get-Random -Min 2 -Max 6)
    }
}
Send 'armed' 'armed'
$bad = 0; $sent = 0
while ($true) {
    $named = curl.exe -s -o NUL -w '%{http_code} dns %{time_namelookup}' --max-time 5 https://api.github.com/zen
    $pinned = curl.exe -s -o NUL -w '%{http_code}' --max-time 5 --resolve "api.github.com:443:$Ip" https://api.github.com/zen
    "$(Get-Date -f HH:mm:ss) named $named | pinned $pinned" | Add-Content -Path "$Dir/watch.log"
    $bad = if ($named -match '^000') { $bad + 1 } else { 0 }
    if (Test-Path "$Dir/done") { Send 'done' ((Get-Content "$Dir/progress" -Raw) + (Get-Content "$Dir/watch.log" -Raw)); exit }
    if ($bad -ge 3) {
        $sent++
        $r = "== $(Get-Date -f o)`n" + (Get-Content "$Dir/progress" -Tail 12 | Out-String) + (Get-Content "$Dir/watch.log" -Tail 25 | Out-String)
        Send "stall-$sent-early" $r
        $r += "== dnscache`n" + (sc.exe queryex dnscache | Out-String)
        $r += "== direct query`n" + (nslookup.exe -timeout=3 api.github.com 168.63.129.16 2>&1 | Out-String)
        $r += "== ip`n" + (ipconfig.exe /all | Out-String)
        $r += "== route`n" + (route.exe print -4 | Out-String)
        $r += "== processes`n" + (tasklist.exe | Select-String 'myce|Mycelium|msiexec|pwsh|Runner|svchost' | Select-Object -Last 40 | Out-String)
        $r += "== events`n" + (Get-WinEvent -FilterHashtable @{ LogName = 'System', 'Application'; StartTime = (Get-Date).AddMinutes(-2) } -ErrorAction SilentlyContinue | ForEach-Object { "$($_.TimeCreated.ToString('HH:mm:ss')) $($_.ProviderName) $($_.Id) $(($_.Message -split "`n")[0])" } | Out-String)
        Send "stall-$sent" $r
        if ($sent -ge 3) { exit }
        $bad = 0; Start-Sleep 20
    }
    Start-Sleep 1
}
