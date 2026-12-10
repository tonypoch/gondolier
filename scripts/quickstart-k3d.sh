#!/usr/bin/env bash
set -euo pipefail

# Gondolier 60-second k3d Quickstart
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/tonypoch/gondolier/main/scripts/quickstart-k3d.sh | bash
# Optional env overrides:
#   CLUSTER_NAME=gondolier-quickstart GONDOLIER_VERSION=1.2.0 OPERATOR_VERSION=0.3.0 HTTP_PORT=8080

CLUSTER_NAME="${CLUSTER_NAME:-gondolier-quickstart}"
NAMESPACE="${NAMESPACE:-gondolier}"
OPERATOR_NS="${OPERATOR_NS:-gondolier-system}"
GONDOLIER_VERSION="${GONDOLIER_VERSION:-1.2.0}"
OPERATOR_VERSION="${OPERATOR_VERSION:-0.3.0}"
HTTP_PORT="${HTTP_PORT:-8080}"

for bin in k3d kubectl helm; do
  if ! command -v "$bin" >/dev/null 2>&1; then
    echo "error: required tool '$bin' not found in PATH" >&2
    exit 1
  fi
done

echo "==> [1/4] Ensuring k3d cluster '${CLUSTER_NAME}' (HTTP port ${HTTP_PORT})..."
if ! k3d cluster list -o json | grep -q "\"name\":\"${CLUSTER_NAME}\""; then
  k3d cluster create "${CLUSTER_NAME}" \
    --agents 1 \
    -p "${HTTP_PORT}:80@loadbalancer" \
    --wait
fi
kubectl config use-context "k3d-${CLUSTER_NAME}" >/dev/null

echo "==> [2/4] Installing gondolier-operator v${OPERATOR_VERSION} from GHCR OCI..."
helm upgrade --install gondolier-operator \
  oci://ghcr.io/tonypoch/charts/gondolier-operator \
  --version "${OPERATOR_VERSION}" \
  -n "${OPERATOR_NS}" --create-namespace --wait

echo "==> [3/4] Deploying GondolierPlatform (11 microservices + PostgreSQL + Prometheus + Ingress)..."
kubectl create namespace "${NAMESPACE}" --dry-run=client -o yaml | kubectl apply -f -
cat <<EOF | kubectl -n "${NAMESPACE}" apply -f -
apiVersion: gondolier.io/v1alpha1
kind: GondolierPlatform
metadata:
  name: gondolier
spec:
  mode: distributed
  image: ghcr.io/tonypoch/gondolier:${GONDOLIER_VERSION}
  postgresql:
    enabled: true
    storageSize: 2Gi
  prometheus:
    enabled: true
  ingress:
    enabled: true
    className: traefik
    uiHost: gondolier.127.0.0.1.sslip.io
    apiHost: api.gondolier.127.0.0.1.sslip.io # gitleaks:allow
  services:
    doge:
      replicas: 2
    dogana:
      replicas: 2
EOF

echo "==> [4/4] Waiting for all 11 Gondolier microservices to become Ready..."
for i in $(seq 1 60); do
  phase="$(kubectl -n "${NAMESPACE}" get gondolierplatform gondolier -o jsonpath='{.status.phase}' 2>/dev/null || true)"
  ready="$(kubectl -n "${NAMESPACE}" get gondolierplatform gondolier -o jsonpath='{.status.readyServices}' 2>/dev/null || echo 0)"
  total="$(kubectl -n "${NAMESPACE}" get gondolierplatform gondolier -o jsonpath='{.status.totalServices}' 2>/dev/null || echo 11)"
  echo "    [${i}/60] phase=${phase:-Pending} ready=${ready}/${total}"
  if [ "${phase}" = "Ready" ] && [ "${ready}" = "${total}" ] && [ "${total}" != "0" ]; then
    break
  fi
  sleep 3
done

echo ""
echo "Gondolier is READY!"
echo "  Piazza Web UI : http://gondolier.127.0.0.1.sslip.io:${HTTP_PORT}"
echo "  Dogana API    : http://api.gondolier.127.0.0.1.sslip.io:${HTTP_PORT}"
echo "  CLI check     : gdl --dogana-url=http://api.gondolier.127.0.0.1.sslip.io:${HTTP_PORT} doctor"
echo "  Cleanup       : k3d cluster delete ${CLUSTER_NAME}"
