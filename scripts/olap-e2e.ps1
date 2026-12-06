# End-to-end del pipeline OLAP (equivalente a olap-e2e.sh).
# ADVERTENCIA: crea/modifica citas y lotes; usar en entorno de prueba.
$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
if (-not (Test-Path .env)) { throw 'Falta .env: ejecuta cp .env.example .env' }

Get-Content .env | ForEach-Object {
  if ($_ -match '^\s*([A-Z0-9_]+)=(.*)$') { Set-Item -Path "Env:$($Matches[1])" -Value $Matches[2] }
}
$api = if ($env:API_URL) { $env:API_URL } else { 'http://localhost:8080' }
$kc = if ($env:KC_URL) { $env:KC_URL } else { 'http://localhost:8081/realms/medicitas/protocol/openid-connect/token' }
$stamp = (Get-Date).ToUniversalTime().ToString('yyyyMMddTHHmmssZ')
$historico = "e2e-historico-$stamp"
$incremental = "e2e-incremental-$stamp"
$logical = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ss')

Write-Host '=== 1. Arrancar stack ==='
docker compose up -d --build --wait
if ($LASTEXITCODE -ne 0) { throw 'No se pudo arrancar el stack' }

Write-Host '=== 2. Carga histórica ==='
docker compose --profile olap run --rm olap-extractor --mode initial --batch-id $historico
docker compose exec -T airflow airflow dags test medicitas_olap $logical --conf "{`"batch_id`":`"$historico`",`"periodo_desde`":`"2026-01-01`",`"periodo_hasta`":`"2027-01-01`"}"

Write-Host '=== 3. Cambio en el OLTP ==='
$token = (Invoke-RestMethod -Method Post -Uri $kc -Body @{
  grant_type = 'password'; client_id = 'medicitas-api'; username = 'recepcion1'; password = $env:MED_TEST_PASSWORD
}).access_token
$fecha = (Get-Date).AddDays(21).AddDays((7 - [int](Get-Date).AddDays(21).DayOfWeek) % 7).ToString('yyyy-MM-dd')
$headers = @{ Authorization = "Bearer $token"; 'Content-Type' = 'application/json' }
Invoke-RestMethod -Method Post -Uri "$api/api/citas" -Headers $headers -Body (@{
  pacienteId = 1; profesionalId = 1; servicioId = 1; inicio = "${fecha}T08:00:00-06:00"
} | ConvertTo-Json) | Select-Object -First 1 | ConvertTo-Json -Depth 3

Write-Host '=== 4. Carga incremental ==='
docker compose --profile olap run --rm olap-extractor --mode incremental --batch-id $incremental
docker compose exec -T airflow airflow dags test medicitas_olap $logical --conf "{`"batch_id`":`"$incremental`",`"periodo_desde`":`"2026-01-01`",`"periodo_hasta`":`"2027-01-01`"}"

Write-Host '=== 5. Verificación ==='
docker compose exec -T spark-thrift-server /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000/medicitas_olap -n hive -e 'SELECT COUNT(*) AS citas FROM v_citas; SELECT * FROM v_ultima_carga;'
Get-Content analytics\metrics\dag_runs.jsonl -Tail 2
Invoke-WebRequest -UseBasicParsing "$($api -replace ':8080',':8088')/health" | Select-Object -ExpandProperty StatusCode
Write-Host "E2E OLAP completado: $historico -> $incremental"
