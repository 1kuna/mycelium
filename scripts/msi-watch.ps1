param($Dir, $Id, $Ip)
$token = [IO.File]::ReadAllText("$Dir/token")
function Send($name, $text) {
    @{ message = "$Id $name"; branch = "t3/msi-stall-$Id"; content = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($text)) } | ConvertTo-Json | Set-Content -Path "$Dir/body.json"
    foreach ($i in 1..8) {
        $code = curl.exe -s -o NUL -w '%{http_code}' --max-time 15 --resolve "api.github.com:443:$Ip" -X PUT -H "Authorization: Bearer $token" -H 'User-Agent: ci' --data-binary "@$Dir/body.json" "https://api.github.com/repos/1kuna/mycelium/contents/$Id/$name.txt"
        if ($code -match '^20') { return }
        "$(Get-Date -f HH:mm:ss) send $name $code" | Add-Content -Path "$Dir/watch.log"; Start-Sleep (Get-Random -Min 2 -Max 6)
    }
}
Send 'armed' 'armed'
$seen = @{}; $n = 0; $dead = 0
while ($true) {
    $done = Test-Path "$Dir/done"
    $text = ''
    foreach ($f in @(Get-ChildItem "$Dir/x*.log") + @(Get-Item "$Dir/progress")) {
        # msiexec holds its log open
        $h = [IO.File]::Open($f.FullName, 'Open', 'Read', 'ReadWrite,Delete')
        if (!$seen[$f.Name]) { $seen[$f.Name] = 0 }
        if ($h.Length -gt $seen[$f.Name]) {
            [void]$h.Seek($seen[$f.Name], 'Begin'); $b = [byte[]]::new($h.Length - $seen[$f.Name]); [void]$h.Read($b, 0, $b.Length); $seen[$f.Name] = $h.Length
            $enc = if ($f.Name -like 'x*') { [Text.Encoding]::Unicode } else { [Text.Encoding]::UTF8 }
            $text += "== $($f.Name) $(Get-Date -f HH:mm:ss.fff)`n" + $enc.GetString($b)
        }
        $h.Dispose()
    }
    if ($text) { $n++; Send ('live-{0:d4}' -f $n) $text }
    if ($done) { Send 'done' (Get-Content "$Dir/progress" -Raw); exit }
    Start-Sleep -Milliseconds 300
}
