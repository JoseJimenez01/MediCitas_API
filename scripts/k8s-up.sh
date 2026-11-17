#!/usr/bin/env sh
set -eu
cd "$(dirname "$0")/.."

cluster="medicitas-api"
secret_file="k8s/overlays/local/secrets.env"
secret_example="k8s/overlays/local/secrets.env.example"

# Si no existe secrets.env se crea desde la plantilla. La plantilla trae valores de
# desarrollo validos; se recomienda cambiarlos para ambientes compartidos.
if [ ! -f "$secret_file" ]; then
  cp "$secret_example" "$secret_file"
  echo "Se creo $secret_file desde el ejemplo."
fi

docker build -t medicitas-api:local .
if ! kind get clusters | grep -qx "$cluster"; then
  kind create cluster --name "$cluster" --config k8s/overlays/local/kind-config.yaml
fi
kind load docker-image medicitas-api:local --name "$cluster"
kubectl --context kind-medicitas-api apply -k k8s/overlays/local
kubectl --context kind-medicitas-api wait -n medicitas-api --for=condition=available deployment/postgres --timeout=180s
kubectl --context kind-medicitas-api wait -n medicitas-api --for=condition=available deployment/keycloak --timeout=300s
kubectl --context kind-medicitas-api rollout restart deployment/medicitas-api -n medicitas-api
kubectl --context kind-medicitas-api rollout status deployment/medicitas-api -n medicitas-api --timeout=180s
kubectl --context kind-medicitas-api get pods -n medicitas-api
echo "API disponible en http://localhost:8081"
