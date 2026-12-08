# Load benchmark: ingest throughput, delivery throughput and end-to-end latency
# for several worker concurrency levels.
#
# Run as a script (not dot-sourced):
#   .\scripts\bench.ps1 [-Events 2000] [-Endpoints 2] [-Clients 16] [-Workers 1,5,10,20] [-PollInterval 1s] [-Rate 0]
#
# NOTE: before every run it deletes ALL events (and so deliveries and attempts)
# from the local development database, plus the endpoints of its own throwaway
# application, so that every run starts from the same state.
param(
  [int]$Events = 2000,
  [int]$Endpoints = 2,
  [int]$Clients = 16,
  [int[]]$Workers = @(1, 5, 10, 20),
  [string]$PollInterval = "1s",
  [double]$Rate = 0
)

. (Join-Path $PSScriptRoot "e2e.ps1")

if ($created -notmatch 'application ([0-9a-f-]{36})') { throw "could not find the application id in: $created" }
$appId = $Matches[1]

go build -o loadgen.exe ./cmd/loadgen
if ($LASTEXITCODE -ne 0) { throw "build failed: loadgen" }

try {
  $cpu = Get-CimInstance Win32_Processor | Select-Object -First 1
  $mem = [math]::Round((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory / 1GB, 1)
  $hardware = "{0}, {1} logical processors, {2} GB RAM" -f $cpu.Name.Trim(), $cpu.NumberOfLogicalProcessors, $mem
} catch { $hardware = "(could not be read)" }

$baseDb = $env:HOOKLINE_DATABASE_URL
$env:HOOKLINE_POLL_INTERVAL = $PollInterval
$rows = New-Object System.Collections.ArrayList

try {
  Start-Api
  foreach ($w in $Workers) {
    docker compose exec -T postgres psql -U hookline -d hookline -c "DELETE FROM events" -c "DELETE FROM endpoints WHERE application_id = '$appId'" | Out-Null
    $env:HOOKLINE_WORKER_CONCURRENCY = "$w"
    # The default connection pool holds one connection per CPU; give every worker goroutine its own.
    $env:HOOKLINE_DATABASE_URL = "$baseDb&pool_max_conns=$($w + 4)"
    Start-Worker

    Write-Host ""
    Write-Host "=== workers=$w, poll interval $PollInterval ===" -ForegroundColor Cyan
    $label = "workers=$w poll=$PollInterval"
    if ($Rate -gt 0) { $label += " rate=$Rate/s" }
    $loadArgs = @("-api", "http://localhost:8080", "-key", $key, "-events", $Events,
                  "-endpoints", $Endpoints, "-clients", $Clients, "-label", $label)
    if ($Rate -gt 0) { $loadArgs += @("-rate", $Rate) }

    # Streamed line by line, so progress is visible while the run is going.
    & .\loadgen.exe @loadArgs | ForEach-Object {
      Write-Host $_
      if ("$_" -like "|*") { [void]$rows.Add("$_") }
    }
    if ($LASTEXITCODE -ne 0) { Write-Host "loadgen failed for workers=$w" -ForegroundColor Red }

    Stop-Worker
    $env:HOOKLINE_DATABASE_URL = $baseDb
    Start-Sleep 1
  }
}
finally {
  Stop-All
  $env:HOOKLINE_DATABASE_URL = $baseDb
  Remove-Item Env:HOOKLINE_POLL_INTERVAL, Env:HOOKLINE_WORKER_CONCURRENCY -ErrorAction SilentlyContinue
}

Write-Host ""
Write-Host "Hardware: $hardware"
Write-Host "Results (paste into docs/benchmarks.md):"
& .\loadgen.exe -header
$rows | ForEach-Object { Write-Host $_ }