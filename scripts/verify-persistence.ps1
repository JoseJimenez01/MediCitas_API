# CA1 / E2-11: verifica persistencia del warehouse y Superset tras reiniciar.
$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
if (-not (Test-Path .env)) { throw 'Falta .env: ejecuta cp .env.example .env' }

function Fail($msg) { throw "FALLO: $msg" }

function Get-Count {
  $old = $ErrorActionPreference
  $ErrorActionPreference = 'Continue'
  $out = docker compose exec -T spark-thrift-server /opt/spark/bin/beeline `
    -u jdbc:hive2://localhost:10000/medicitas_olap -n hive `
    -e 'SELECT COUNT(*) FROM medicitas_olap.v_citas;' 2>$null
  $ErrorActionPreference = $old
  $line = $out | Where-Object { $_ -match '^\|\s+\d+\s+\|' } | Select-Object -First 1
  if ($line -match '(\d+)') { return $Matches[1] }
  return $null
}

function Get-DashboardCount {
  $code = @'
from superset.app import create_app
app = create_app()
app.app_context().push()
from superset import db
from superset.models.dashboard import Dashboard
print(db.session.query(Dashboard).filter_by(slug="medicitas-olap").count())
'@
  $old = $ErrorActionPreference
  $ErrorActionPreference = 'Continue'
  $out = $code | docker compose exec -T superset python - 2>$null
  $ErrorActionPreference = $old
  return ($out | Select-Object -Last 1)
}

Write-Host '=== 1. Asegurar stack y carga inicial ==='
docker compose up -d --build
docker compose up -d --wait bd auth api airflow spark-thrift-server hive-metastore superset
if ($LASTEXITCODE -ne 0) { Fail 'no se pudo arrancar el stack' }

$before = Get-Count
if (-not $before) {
  Write-Host 'Warehouse vacio: ejecutando carga inicial del DAG'
  docker compose exec -T airflow airflow dags test medicitas_olap
  if ($LASTEXITCODE -ne 0) { Fail 'fallo la carga inicial' }
  $before = Get-Count
}
if (-not $before) { Fail 'no se pudo leer el conteo antes del reinicio' }
Write-Host "Citas antes del reinicio: $before"

Write-Host '=== 2. Reiniciar metastore, Thrift y Superset en orden ==='
docker compose restart hive-metastore
docker compose up -d --wait hive-metastore
if ($LASTEXITCODE -ne 0) { Fail 'no se pudo reiniciar el metastore' }
docker compose restart spark-thrift-server
docker compose up -d --wait spark-thrift-server
if ($LASTEXITCODE -ne 0) { Fail 'no se pudo reiniciar el Thrift Server' }
docker compose restart superset
docker compose up -d --wait superset
if ($LASTEXITCODE -ne 0) { Fail 'no se pudo reiniciar Superset' }

$after = Get-Count
if (-not $after) { Fail 'no se pudo leer el conteo despues del reinicio' }
if ($after -ne $before) { Fail "el conteo cambio: $before -> $after" }

$dashboards = '0'
for ($i = 0; $i -lt 30; $i++) {
  $dashboards = Get-DashboardCount
  if ($dashboards -eq '1') { break }
  Start-Sleep -Seconds 2
}
if ($dashboards -ne '1') { Fail 'el dashboard medicitas-olap no sobrevivió al reinicio' }

Write-Host "OK: $after citas, tablas registradas y dashboard presente tras reiniciar (CA1)."
