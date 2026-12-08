# Chaos test: kills workers and restarts Postgres while deliveries are in flight,
# then verifies that nothing was lost or left stuck.
#
# Run as a script (not dot-sourced) from any PowerShell window:
#   .\scripts\chaos.ps1 [-Events 300] [-Workers 3] [-ChaosSeconds 25] [-TimeoutSeconds 180]
param(
  [int]$Events = 300,
  [int]$Workers = 3,
  [int]$ChaosSeconds = 25,
  [int]$TimeoutSeconds = 180
)

. (Join-Path $PSScriptRoot "e2e.ps1")

# Chaos-specific settings, applied to the processes started below and restored at the end.
$chaosEnv = [ordered]@{
  HOOKLINE_MAX_ATTEMPTS       = "6"
  HOOKLINE_RETRY_BASE         = "1s"
  HOOKLINE_RETRY_CAP          = "4s"
  HOOKLINE_BREAKER_THRESHOLD  = "0"
  HOOKLINE_WORKER_CONCURRENCY = "2"
  HOOKLINE_DELIVERY_TIMEOUT   = "3s"
  HOOKLINE_LEASE_DURATION     = "10s"
}
$savedEnv = @{}
foreach ($k in $chaosEnv.Keys) {
  $savedEnv[$k] = [Environment]::GetEnvironmentVariable($k, "Process")
  [Environment]::SetEnvironmentVariable($k, $chaosEnv[$k], "Process")
}

if ($created -notmatch 'application ([0-9a-f-]{36})') { throw "could not find the application id in: $created" }
$appId = $Matches[1]

function Invoke-SqlLines([string]$sql) {
  $out = docker compose exec -T postgres psql -U hookline -d hookline -At -c $sql 2>$null
  if ($LASTEXITCODE -ne 0) { return $null }
  return ,@($out | Where-Object { $_ -and $_.ToString().Trim() -ne "" } | ForEach-Object { $_.ToString().Trim() })
}
function Invoke-SqlScalar([string]$sql) {
  $lines = Invoke-SqlLines $sql
  if ($null -eq $lines -or $lines.Count -eq 0) { return $null }
  return $lines[0]
}
function Get-Count([string]$sql) {
  $v = Invoke-SqlScalar $sql
  if ($null -eq $v) { return $null }
  return [int]$v
}
function Wait-Db {
  for ($i = 0; $i -lt 30; $i++) {
    if ($null -ne (Invoke-SqlScalar "SELECT 1")) { return }
    Start-Sleep 2
  }
}
function New-ChaosEndpoint([string]$url) {
  $body = @{ url = $url } | ConvertTo-Json -Compress
  Invoke-RestMethod -Method Post -Uri http://localhost:8080/v1/endpoints -Headers $h -ContentType "application/json" -Body $body
}
function Get-SetDiff($a, $b) {
  $set = New-Object 'System.Collections.Generic.HashSet[string]'
  foreach ($x in @($b)) { [void]$set.Add([string]$x) }
  foreach ($x in @($a)) { if (-not $set.Contains([string]$x)) { [string]$x } }
}

$pendingSql = "SELECT count(*) FROM deliveries d JOIN events e ON e.id = d.event_id WHERE e.application_id = '$appId' AND d.state = 'pending'"

try {
  Start-Api
  $epA = New-ChaosEndpoint "http://127.0.0.1:9000/hook"   # reliable
  $epB = New-ChaosEndpoint "http://127.0.0.1:9001/hook"   # fails 30% of requests
  $recvA = Start-Process .\receiver.exe -ArgumentList "-addr 127.0.0.1:9000 -secret $($epA.secret) -delay 300ms" -WindowStyle Minimized -PassThru
  $recvB = Start-Process .\receiver.exe -ArgumentList "-addr 127.0.0.1:9001 -secret $($epB.secret) -delay 300ms -fail-rate 0.3" -WindowStyle Minimized -PassThru
  Start-Sleep 1

  Write-Host "Ingesting $Events events (2 deliveries each)..."
  $sent = 0; $ingestFailed = 0
  for ($i = 1; $i -le $Events; $i++) {
    $hh = @{ Authorization = "Bearer $key"; "Idempotency-Key" = "chaos-$i-" + [guid]::NewGuid().ToString("N") }
    $body = '{"type":"order.created","payload":{"n":' + $i + '}}'
    try {
      Invoke-RestMethod -Method Post -Uri http://localhost:8080/v1/events -Headers $hh -ContentType "application/json" -Body $body | Out-Null
      $sent++
    } catch { $ingestFailed++ }
  }
  Write-Host "Ingested $sent, failed $ingestFailed. Starting $Workers workers and the chaos."

  $procs = @(1..$Workers | ForEach-Object { Start-Process .\hookline.exe -ArgumentList "worker" -WindowStyle Minimized -PassThru })
  $kills = 0; $outages = 0; $dbRestarts = 0
  $dbAt = $ChaosSeconds * 0.3
  $outageAt = $ChaosSeconds * 0.6
  $dbDone = $false; $outageDone = $false
  $t0 = Get-Date
  $nextKill = $t0.AddSeconds(2)
  $lastReport = -5
  $pending = $null

  while ($true) {
    $elapsed = ((Get-Date) - $t0).TotalSeconds
    if ($elapsed -gt $TimeoutSeconds) { break }
    $pending = Get-Count $pendingSql
    if ($elapsed -ge ($lastReport + 5)) {
      $lastReport = $elapsed
      Write-Host ("[{0,5:N1}s] pending deliveries: {1}" -f $elapsed, $pending)
    }
    if ($elapsed -ge 5 -and $pending -eq 0) { break }

    if ($elapsed -lt $ChaosSeconds) {
      if (-not $dbDone -and $elapsed -ge $dbAt) {
        $dbDone = $true
        Write-Host ("[{0,5:N1}s] CHAOS: restarting Postgres" -f $elapsed)
        docker compose restart postgres 2>&1 | Out-Null
        $dbRestarts++
      } elseif (-not $outageDone -and $elapsed -ge $outageAt) {
        $outageDone = $true
        Write-Host ("[{0,5:N1}s] CHAOS: killing ALL workers for 3 seconds" -f $elapsed)
        foreach ($p in $procs) { Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue }
        Start-Sleep 3
        $procs = @(1..$Workers | ForEach-Object { Start-Process .\hookline.exe -ArgumentList "worker" -WindowStyle Minimized -PassThru })
        $outages++
      } elseif ((Get-Date) -ge $nextKill) {
        $i = Get-Random -Minimum 0 -Maximum $procs.Count
        Write-Host ("[{0,5:N1}s] CHAOS: killing worker {1} and starting a replacement" -f $elapsed, $i)
        Stop-Process -Id $procs[$i].Id -Force -ErrorAction SilentlyContinue
        $procs[$i] = Start-Process .\hookline.exe -ArgumentList "worker" -WindowStyle Minimized -PassThru
        $kills++
        $nextKill = (Get-Date).AddSeconds((Get-Random -Minimum 2 -Maximum 5))
      }
    }
    Start-Sleep -Milliseconds 500
  }
  $elapsed = ((Get-Date) - $t0).TotalSeconds

  Wait-Db
  $pendingFinal = Get-Count $pendingSql
  Write-Host ("Run finished after {0:N1}s; pending deliveries: {1}" -f $elapsed, $pendingFinal)

  # ---- verification ----
  $eventsInDb = Get-Count "SELECT count(*) FROM events WHERE application_id = '$appId'"
  $badEvents = Get-Count "SELECT count(*) FROM (SELECT e.id FROM events e LEFT JOIN deliveries d ON d.event_id = e.id WHERE e.application_id = '$appId' GROUP BY e.id HAVING count(d.id) <> 2) x"
  $badAttempts = Get-Count "SELECT count(*) FROM delivery_attempts a JOIN deliveries d ON d.id = a.delivery_id JOIN events e ON e.id = d.event_id WHERE e.application_id = '$appId' AND a.attempt_number > d.attempt_count"
  $claimLine = Invoke-SqlScalar "SELECT COALESCE(sum(d.attempt_count), 0) || '|' || (SELECT count(*) FROM delivery_attempts a2 JOIN deliveries d2 ON d2.id = a2.delivery_id JOIN events e2 ON e2.id = d2.event_id WHERE e2.application_id = '$appId') FROM deliveries d JOIN events e ON e.id = d.event_id WHERE e.application_id = '$appId'"
  $claims = 0; $recorded = 0
  if ($claimLine) { $parts = $claimLine -split '\|'; $claims = [int]$parts[0]; $recorded = [int]$parts[1] }

  $counts = @{}
  foreach ($l in @(Invoke-SqlLines "SELECT d.endpoint_id::text, d.state, count(*) FROM deliveries d JOIN events e ON e.id = d.event_id WHERE e.application_id = '$appId' GROUP BY 1, 2")) {
    $p = $l -split '\|'
    $counts["$($p[0])|$($p[1])"] = [int]$p[2]
  }
  function Get-StateCount($ep, $state) { if ($counts.ContainsKey("$ep|$state")) { $counts["$ep|$state"] } else { 0 } }

  $deliveredIdsSql = "SELECT d.event_id::text FROM deliveries d JOIN events e ON e.id = d.event_id WHERE e.application_id = '$appId' AND d.state = 'delivered' AND d.endpoint_id = '{0}'"
  $deliveredA = Invoke-SqlLines ($deliveredIdsSql -f $epA.id)
  $deliveredB = Invoke-SqlLines ($deliveredIdsSql -f $epB.id)
  $statsA = Invoke-RestMethod http://127.0.0.1:9000/stats
  $statsB = Invoke-RestMethod http://127.0.0.1:9001/stats
  $ackedA = @($statsA.acked_event_ids)
  $ackedB = @($statsB.acked_event_ids)
  $deliveredNotAckedA = @(Get-SetDiff $deliveredA $ackedA).Count
  $deliveredNotAckedB = @(Get-SetDiff $deliveredB $ackedB).Count
  $ackedNotDeliveredA = @(Get-SetDiff $ackedA $deliveredA).Count
  $ackedNotDeliveredB = @(Get-SetDiff $ackedB $deliveredB).Count

  $results = New-Object System.Collections.ArrayList
  function Add-Check([string]$name, [bool]$ok, [string]$detail) {
    [void]$results.Add([pscustomobject]@{ Check = $name; Result = $(if ($ok) { "PASS" } else { "FAIL" }); Detail = $detail })
  }
  $aDel = Get-StateCount $epA.id "delivered"; $aDead = Get-StateCount $epA.id "dead"
  $bDel = Get-StateCount $epB.id "delivered"; $bDead = Get-StateCount $epB.id "dead"

  Add-Check "All events ingested" ($sent -eq $Events -and $ingestFailed -eq 0) "$sent of $Events"
  Add-Check "All events stored" ($eventsInDb -eq $Events) "$eventsInDb in the database"
  Add-Check "Every event has exactly 2 deliveries" ($badEvents -eq 0) "$badEvents events with another count"
  Add-Check "No stuck deliveries (none pending)" ($pendingFinal -eq 0) "$pendingFinal pending"
  Add-Check "Reliable endpoint: every delivery delivered" ($aDel -eq $Events -and $aDead -eq 0) "$aDel delivered, $aDead dead"
  Add-Check "Flaky endpoint: every delivery delivered or dead" (($bDel + $bDead) -eq $Events) "$bDel delivered, $bDead dead"
  Add-Check "Delivered means the receiver acknowledged it (reliable)" ($deliveredNotAckedA -eq 0) "$deliveredNotAckedA delivered without an ack"
  Add-Check "Delivered means the receiver acknowledged it (flaky)" ($deliveredNotAckedB -eq 0) "$deliveredNotAckedB delivered without an ack"
  Add-Check "Recorded attempt numbers never exceed the claim counter" ($badAttempts -eq 0) "$badAttempts violations"

  Write-Host ""
  $results | Format-Table -AutoSize | Out-String | Write-Host
  Write-Host "Observations (not pass/fail):"
  Write-Host ("  chaos actions:          {0} worker kills, {1} total outage, {2} Postgres restart" -f $kills, $outages, $dbRestarts)
  Write-Host ("  duplicate acks:         reliable {0}, flaky {1}  (the same event acknowledged twice: at-least-once at work; 0 is possible)" -f $statsA.duplicate_acks, $statsB.duplicate_acks)
  Write-Host ("  receiver requests:      reliable {0}, flaky {1}" -f $statsA.requests, $statsB.requests)
  Write-Host ("  acked but not delivered in the DB: reliable {0}, flaky {1}" -f $ackedNotDeliveredA, $ackedNotDeliveredB)
  Write-Host ("  attempts claimed {0}, recorded {1}, never recorded {2}  (workers killed or database down mid-attempt)" -f $claims, $recorded, ($claims - $recorded))

  $failedChecks = @($results | Where-Object { $_.Result -eq "FAIL" })
  Write-Host ""
  if ($failedChecks.Count -eq 0) {
    Write-Host "CHAOS TEST PASSED" -ForegroundColor Green
  } else {
    Write-Host ("CHAOS TEST FAILED ({0} checks)" -f $failedChecks.Count) -ForegroundColor Red
  }
}
finally {
  Stop-All
  foreach ($k in $chaosEnv.Keys) { [Environment]::SetEnvironmentVariable($k, $savedEnv[$k], "Process") }
}