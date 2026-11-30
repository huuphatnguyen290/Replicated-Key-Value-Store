param(
    [Parameter(Mandatory=$true)]
    [ValidateSet('partition','isolate','heal','latency','clear-latency','restart-all','restart-leader','kill-leader')]
    [string]$Action,
    [ValidateRange(0,5)][int]$From,
    [ValidateRange(0,5)][int]$To,
    [ValidateRange(0,60000)][int]$DelayMs,
    [ValidateRange(0,60000)][int]$JitterMs
)
$ErrorActionPreference = 'Stop'
$base = if ($env:QKV_PROXY_URL) { [uri]$env:QKV_PROXY_URL } else { [uri]'http://127.0.0.1:8474' }
if (-not $base.IsLoopback -or $base.Scheme -ne 'http') { throw 'Use a loopback HTTP proxy endpoint' }
function Set-ProxyGroup([int[]]$Group) {
    foreach ($source in 1..5) {
        foreach ($target in 1..5) {
            if ($source -eq $target) { continue }
            $enabled = ($Group -contains $source) -eq ($Group -contains $target)
            $body = @{enabled=$enabled} | ConvertTo-Json -Compress
            Invoke-RestMethod -Method Post -ContentType 'application/json' -Body $body -Uri ([uri]::new($base,"/proxies/n$source-n$target")) | Out-Null
        }
    }
}
Push-Location (Join-Path $PSScriptRoot '..')
try {
    switch ($Action) {
        'partition' { if ($From -lt 1 -or $To -lt 1 -or $From -eq $To) { throw 'Specify two different nodes' }; Set-ProxyGroup @($From,$To) }
        'isolate' { if ($From -lt 1) { throw 'Specify one node' }; Set-ProxyGroup @($From) }
        'heal' { Set-ProxyGroup @() }
        { $_ -in 'latency','clear-latency' } {
            if ($From -lt 1 -or $To -lt 1 -or $From -eq $To) { throw 'Specify two different nodes' }
            $route = "/proxies/n$From-n$To/toxics"
            if ($Action -eq 'latency') {
                $body = @{name='latency'; type='latency'; stream='upstream'; attributes=@{latency=$DelayMs;jitter=$JitterMs}} | ConvertTo-Json -Compress
                Invoke-RestMethod -Method Post -ContentType 'application/json' -Body $body -Uri ([uri]::new($base,$route)) | Out-Null
            } else {
                Invoke-RestMethod -Method Delete -Uri ([uri]::new($base,"$route/latency")) | Out-Null
            }
        }
        'restart-all' { docker compose restart node-1 node-2 node-3 node-4 node-5 }
        { $_ -in 'restart-leader','kill-leader' } {
            $leader = & "$PSScriptRoot/kvctl.ps1" leader
            if ($LASTEXITCODE -ne 0 -or $leader -notmatch '^node-[1-5]$') { throw 'Could not discover the leader' }
            if ($Action -eq 'kill-leader') { docker compose kill -s SIGKILL $leader } else { docker compose restart $leader }
        }
    }
    if ($LASTEXITCODE -and $Action -match 'restart|kill') { exit $LASTEXITCODE }
} finally { Pop-Location }
