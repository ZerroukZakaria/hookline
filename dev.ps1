$env:HOOKLINE_DATABASE_URL = "postgres://hookline:hookline@localhost:5432/hookline?sslmode=disable"
docker compose up -d postgres
Write-Host "Hookline dev environment ready."