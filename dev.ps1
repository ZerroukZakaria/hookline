$env:HOOKLINE_DATABASE_URL = "postgres://hookline:hookline@localhost:5432/hookline?sslmode=disable"
$env:HOOKLINE_ALLOW_HTTP_ENDPOINTS = "true"
$env:HOOKLINE_ALLOW_PRIVATE_TARGETS = "true"
docker compose up -d postgres
Write-Host "Hookline dev environment ready."