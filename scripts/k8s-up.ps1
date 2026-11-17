$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")
Get-Command docker, kind, kubectl -ErrorAction Stop | Out-Null
$cluster = "medicitas-api"
$secretFile = "k8s/overlays/local/secrets.env"
$secretExample = "k8s/overlays/local/secrets.env.example"

if (-not (Test-Path $secretFile)) {
    Copy-Item $secretExample $secretFile
    Write-Host "Se creo $secretFile desde el ejemplo."
}

if (Select-String -Path $secretFile -Pattern "CAMBIAR_" -Quiet) {
    Write-Host "Edite ${secretFile}: todavia contiene valores CAMBIAR_*."
    exit 1
}

docker build -t medicitas-api:local .
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

$previousErrorActionPreference = $ErrorActionPreference
try {
    $ErrorActionPreference = "Continue"
    $clusters = @(kind get clusters 2>$null)
    $clustersExitCode = $LASTEXITCODE
}
finally {
    $ErrorActionPreference = $previousErrorActionPreference
}
if ($clustersExitCode -ne 0) { exit $clustersExitCode }
if ($clusters -notcontains $cluster) {
    kind create cluster --name $cluster --config k8s/overlays/local/kind-config.yaml
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

kind load docker-image medicitas-api:local --name $cluster
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

kubectl --context kind-medicitas-api apply -k k8s/overlays/local
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

kubectl --context kind-medicitas-api wait -n medicitas-api --for=condition=available deployment/postgres --timeout=180s
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
kubectl --context kind-medicitas-api wait -n medicitas-api --for=condition=available deployment/keycloak --timeout=300s
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
kubectl --context kind-medicitas-api rollout restart deployment/medicitas-api -n medicitas-api
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
kubectl --context kind-medicitas-api rollout status deployment/medicitas-api -n medicitas-api --timeout=180s
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
kubectl --context kind-medicitas-api get pods -n medicitas-api
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
Write-Host "API disponible en http://localhost:8081"
