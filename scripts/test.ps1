$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")

Write-Host "=== 1. Arrancando servicios base (Superset se levanta después del warehouse) ==="
docker compose build superset
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
docker compose up -d --build bd auth redis hive-metastore spark-master spark-worker spark-thrift-server airflow api
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
docker compose up -d --wait bd auth api airflow spark-thrift-server
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "=== 2. Asegurando carga inicial del warehouse OLAP ==="
$oldPreference = $ErrorActionPreference
$ErrorActionPreference = 'Continue'
docker compose exec -T spark-thrift-server /opt/spark/bin/beeline `
  -u jdbc:hive2://localhost:10000/medicitas_olap -n hive `
  -e "SELECT COUNT(*) FROM medicitas_olap.v_citas;" *> $null
$ErrorActionPreference = $oldPreference
if ($LASTEXITCODE -ne 0) {
  docker compose exec -T airflow airflow dags test medicitas_olap
  if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

Write-Host "=== 2b. Esperando a Superset (ya existe medicitas_olap) ==="
docker compose up -d --wait superset
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "=== 3. Ejecutando pruebas de Etapa 1 (33 pruebas C# xUnit) ==="
docker compose -f docker-compose.yml -f docker-compose.tests.yml --profile tests run --build --rm tests
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "=== 4. Ejecutando pruebas de Etapa 2 OLAP (159 pruebas pytest unificadas) ==="
docker compose -f docker-compose.yml -f docker-compose.tests.yml --profile tests run --build --rm olap-tests
exit $LASTEXITCODE
