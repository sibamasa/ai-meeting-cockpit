param(
    [int]$Port = 8765,
    [double]$UiLeaseSec = 30,
    [switch]$OpenBrowser
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $RepoRoot

# Fail fast before minting/sending any Owner URL if another listener already owns the port (Round4 P2-5).
$portInUse = $false
$probe = New-Object System.Net.Sockets.TcpClient
try {
    $ar = $probe.BeginConnect("127.0.0.1", $Port, $null, $null)
    if ($ar.AsyncWaitHandle.WaitOne(150, $false) -and $probe.Connected) {
        $probe.EndConnect($ar)
        $portInUse = $true
    }
} catch {
    $portInUse = $false
} finally {
    $probe.Dispose()
}
if ($portInUse) {
    throw "Port $Port is already in use on 127.0.0.1. Refusing to start or send an Owner URL to an existing listener."
}

# Always mint a fresh per-launch one-time bootstrap secret (never reuse stale shell env; Round4 P1-1).
$bytes = New-Object byte[] 32
$rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
try {
    $rng.GetBytes($bytes)
} finally {
    $rng.Dispose()
}
$BootstrapToken = [Convert]::ToBase64String($bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_')
$OwnerUrl = "http://127.0.0.1:$Port/?owner_bootstrap=$BootstrapToken"
$HealthUrl = "http://127.0.0.1:$Port/api/health"

Write-Host "Starting AI Meeting Cockpit on http://127.0.0.1:$Port (ui-lease-sec=$UiLeaseSec) ..." -ForegroundColor Cyan
Write-Host "Owner URL (one-time): $OwnerUrl" -ForegroundColor Yellow

$browserJob = $null
# Ensure any stale shell variable is cleared before spawning helper jobs so it is never inherited (Round4 P1-1).
Remove-Item Env:COCKPIT_OWNER_BOOTSTRAP_TOKEN -ErrorAction SilentlyContinue
if ($OpenBrowser) {
    $browserJob = Start-Job -ScriptBlock {
        param([string]$TargetHealthUrl, [string]$TargetOwnerUrl)
        $deadline = (Get-Date).AddSeconds(20)
        while ((Get-Date) -lt $deadline) {
            try {
                $resp = Invoke-WebRequest -UseBasicParsing -Uri $TargetHealthUrl -TimeoutSec 2 -ErrorAction Stop
                if ($resp.StatusCode -eq 200) {
                    $parsed = $resp.Content | ConvertFrom-Json
                    if ($parsed.ok -eq $true) {
                        Start-Process $TargetOwnerUrl
                        return
                    }
                }
            } catch {
                Start-Sleep -Milliseconds 200
            }
        }
    } -ArgumentList $HealthUrl, $OwnerUrl
}

try {
    $env:COCKPIT_OWNER_BOOTSTRAP_TOKEN = $BootstrapToken
    python "$RepoRoot\app\server.py" --host 127.0.0.1 --port $Port --ui-lease-sec $UiLeaseSec
} finally {
    Remove-Item Env:COCKPIT_OWNER_BOOTSTRAP_TOKEN -ErrorAction SilentlyContinue
    if ($null -ne $browserJob) {
        Stop-Job -Job $browserJob -ErrorAction SilentlyContinue | Out-Null
        Remove-Job -Job $browserJob -Force -ErrorAction SilentlyContinue | Out-Null
    }
}
