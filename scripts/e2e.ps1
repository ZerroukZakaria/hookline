# Usage (from anywhere):  . .\scripts\e2e.ps1
# Builds both binaries, creates a throwaway application and API key, and
# defines the helper functions used by the end-to-end scenarios.

Set-Location (Join-Path $PSScriptRoot "..")
. .\dev.ps1
docker compose up -d --wait postgres

Get-Process hookline, receiver -ErrorAction SilentlyContinue | Stop-Process -Force
Start-Sleep 1

$env:HOOKLINE_RETRY_BASE = "2s"
$env:HOOKLINE_RETRY_CAP = "6s"
$env:HOOKLINE_MAX_ATTEMPTS = "4"
$env:HOOKLINE_DELIVERY_TIMEOUT = "3s"
$env:HOOKLINE_LEASE_DURATION = "10s"

go build -o hookline.exe ./cmd/hookline
if ($LASTEXITCODE -ne 0) { throw "build failed: hookline" }
go build -o receiver.exe ./cmd/receiver
if ($LASTEXITCODE -ne 0) { throw "build failed: receiver" }
.\hookline.exe migrate

$appName = "e2e-" + [guid]::NewGuid().ToString("N").Substring(0, 8)
$created = (.\hookline.exe app create --name $appName | Out-String)
if ($created -match '(hl_[A-Za-z0-9_-]+)') { $key = $Matches[1] } else { throw "no API key found in: $created" }
$h = @{ Authorization = "Bearer $key" }

function Start-Api {
  $global:apiProc = Start-Process .\hookline.exe -ArgumentList "api" -PassThru
  Start-Sleep 2
}
function Start-Worker {
  $global:workerProc = Start-Process .\hookline.exe -ArgumentList "worker" -PassThru
  Start-Sleep 1
}
function Stop-Worker {
  if ($workerProc) { Stop-Process -Id $workerProc.Id -Force -ErrorAction SilentlyContinue }
}
function Start-Receiver([string]$flags) {
  if ($recvProc) { Stop-Process -Id $recvProc.Id -Force -ErrorAction SilentlyContinue }
  $global:recvProc = Start-Process .\receiver.exe -ArgumentList "-secret $secret $flags" -PassThru
  Start-Sleep 1
}
function Stop-All {
  Get-Process hookline, receiver -ErrorAction SilentlyContinue | Stop-Process -Force
}
function New-Endpoint {
  $body = '{"url":"http://127.0.0.1:9000/hook"}'
  $global:ep = Invoke-RestMethod -Method Post -Uri http://localhost:8080/v1/endpoints -Headers $h -ContentType "application/json" -Body $body
  $global:secret = $global:ep.secret
}
function Send-Event {
  $hh = @{ Authorization = "Bearer $key"; "Idempotency-Key" = [guid]::NewGuid().ToString() }
  Invoke-RestMethod -Method Post -Uri http://localhost:8080/v1/events -Headers $hh -ContentType "application/json" -Body '{"type":"order.created","payload":{"order_id":1}}'
}
function Show-Event($id) {
  (Invoke-RestMethod -Uri "http://localhost:8080/v1/events/$id" -Headers $h).deliveries | Format-Table state, attempt_count, last_error -AutoSize
}
function Show-Attempts($id) {
  docker compose exec postgres psql -U hookline -d hookline -c "SELECT a.attempt_number, a.status_code, a.error, a.duration_ms FROM delivery_attempts a JOIN deliveries d ON d.id = a.delivery_id WHERE d.event_id = '$id' ORDER BY a.attempt_number"
}

Write-Host "e2e ready: application $appName. Next: Start-Api; Start-Worker; New-Endpoint"