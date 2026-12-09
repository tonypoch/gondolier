#!/usr/bin/env bash
set -euo pipefail

# Full v1.1.0 + v0.2.0 Live Kubernetes E2E Test Suite on k3d-gondolier-lab
# Tests:
#   1. Live OIDC/SSO (Dex v2.45.0 PKCE S256 + Consiglio RBAC + CSRF logout)
#   2. Multi-cluster kubeconfig account via `gdl account add` (at-rest encrypted)
#      + real deployment to allowed namespace `e2e-gw`
#      + rejection of forbidden namespace `kube-system`
#   3. Live Gateway API `HTTPRoute` traffic splitting via Doge `trafficSplit` stages (90/10 -> 0/100)
#      verified directly against Kubernetes API (`kubectl get httproute`)
#   4. Post-E2E `gdl -o table doctor` + tamper-evident `/audit/verify` + cleanup

KUBECTL="${KUBECTL_CMD:-docker exec k3d-gondolier-lab-server-0 kubectl}"
NAMESPACE="${GONDOLIER_NAMESPACE:-gondolier}"
E2E_NS="e2e-gw"
ACCOUNT="k8s-e2e-isolated"
APP="gw-e2e-app"

echo "=================================================================="
echo " Stage 1/4: Live OIDC/SSO (Dex PKCE + Consiglio RBAC + Logout)"
echo "=================================================================="
docker exec -i k3d-gondolier-lab-server-0 kubectl run oidc-e2e-runner -n "$NAMESPACE" \
  --rm -i --restart=Never --image=gondolier:1.1.0 --image-pull-policy=IfNotPresent \
  --overrides='{"spec":{"dnsConfig":{"options":[{"name":"ndots","value":"2"}]}}}' \
  --command -- bash -s < tests/oidc-dex-e2e.sh

echo ""
echo "=================================================================="
echo " Stage 2/4: Multi-Cluster Kubeconfig + AllowedNamespaces + Gateway API"
echo "=================================================================="

# Create isolated E2E namespace and ServiceAccount with permissions on e2e-gw + Gateway API HTTPRoutes
$KUBECTL create namespace "$E2E_NS" --dry-run=client -o yaml | docker exec -i k3d-gondolier-lab-server-0 kubectl apply -f -
docker exec -i k3d-gondolier-lab-server-0 kubectl apply -f - <<EOF
apiVersion: v1
kind: ServiceAccount
metadata:
  name: gondolier-e2e-sa
  namespace: $E2E_NS
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: gondolier-e2e-role
  namespace: $E2E_NS
rules:
  - apiGroups: ["", "apps", "gateway.networking.k8s.io"]
    resources: ["services", "deployments", "pods", "httproutes"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: gondolier-e2e-rb
  namespace: $E2E_NS
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: gondolier-e2e-role
subjects:
  - kind: ServiceAccount
    name: gondolier-e2e-sa
    namespace: $E2E_NS
EOF

# Mint a short-lived ServiceAccount token and grab cluster CA + operator-managed GONDOLIER_AUTH_TOKEN
SA_TOKEN="$($KUBECTL create token gondolier-e2e-sa -n "$E2E_NS" --duration=30m)"
CA_B64="$($KUBECTL get configmap kube-root-ca.crt -n "$E2E_NS" -o jsonpath='{.data.ca\.crt}' | base64 -w0)"
AUTH_TOKEN="$($KUBECTL get secret gondolier-secrets -n "$NAMESPACE" -o jsonpath='{.data.GONDOLIER_AUTH_TOKEN}' | base64 -d)"

cleanup() {
  echo ""
  echo "=== Cleanup: removing $E2E_NS namespace ==="
  $KUBECTL delete namespace "$E2E_NS" --ignore-not-found --wait=false >/dev/null 2>&1 || true
}
trap cleanup EXIT

# Run the in-cluster E2E driver using `gdl` from gondolier:1.1.0
docker exec -i k3d-gondolier-lab-server-0 kubectl run v11-e2e-runner -n "$NAMESPACE" \
  --rm -i --restart=Never --image=gondolier:1.1.0 --image-pull-policy=IfNotPresent \
  --overrides='{"spec":{"dnsConfig":{"options":[{"name":"ndots","value":"2"}]}}}' \
  --env="GONDOLIER_DOGANA_URL=http://gondolier-dogana:7101" \
  --env="GONDOLIER_AUTH_TOKEN=$AUTH_TOKEN" \
  --env="GONDOLIER_USER=admin" \
  --env="SA_TOKEN=$SA_TOKEN" \
  --env="CA_B64=$CA_B64" \
  --env="E2E_NS=$E2E_NS" \
  --env="ACCOUNT=$ACCOUNT" \
  --env="APP=$APP" \
  --command -- bash -s <<'INPOD'
set -euo pipefail

# 1. Build a real multi-cluster kubeconfig file and register via `gdl account add`
cat >/tmp/e2e.kubeconfig <<EOF
apiVersion: v1
kind: Config
current-context: e2e-ctx
clusters:
  - name: e2e-cluster
    cluster:
      server: https://kubernetes.default.svc:443
      certificate-authority-data: ${CA_B64}
contexts:
  - name: e2e-ctx
    context:
      cluster: e2e-cluster
      user: e2e-user
      namespace: ${E2E_NS}
users:
  - name: e2e-user
    user:
      token: ${SA_TOKEN}
EOF

echo "--- Registering multi-cluster account $ACCOUNT (allowedNamespaces=[$E2E_NS]) ---"
gdl account add "$ACCOUNT" \
  --kubeconfig=/tmp/e2e.kubeconfig \
  --kube-context=e2e-ctx \
  --env=stage \
  --namespaces="$E2E_NS" \
  --read=developers,admin \
  --write=admin >/dev/null

gdl -o table account list | grep "$ACCOUNT"

# 2. Create E2E application
gdl app create "$APP" >/dev/null 2>&1 || true

# 3. Positive test: deploy stable & canary Services to allowed namespace `e2e-gw`
cat >/tmp/pipe-deploy.json <<EOF
{
  "application": "${APP}",
  "name": "Deploy Services to Allowed NS",
  "stages": [
    {
      "refId": "1",
      "type": "deployManifest",
      "name": "Deploy Stable & Canary Services",
      "config": {
        "account": "${ACCOUNT}",
        "namespaceOverride": "${E2E_NS}",
        "manifests": [
          {
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": { "name": "checkout-stable", "namespace": "${E2E_NS}" },
            "spec": { "ports": [{ "port": 80, "targetPort": 80 }] }
          },
          {
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": { "name": "checkout-canary", "namespace": "${E2E_NS}" },
            "spec": { "ports": [{ "port": 80, "targetPort": 80 }] }
          }
        ]
      }
    }
  ]
}
EOF
gdl pipeline save /tmp/pipe-deploy.json >/dev/null
EXEC_ID="$(gdl pipeline execute "$APP" "Deploy Services to Allowed NS" | jq -r '.ref // .id' | sed 's|^/pipelines/||')"
for _ in $(seq 1 20); do
  ST="$(gdl pipeline status "$EXEC_ID" | jq -r '.status')"
  [[ "$ST" == "SUCCEEDED" || "$ST" == "TERMINAL" ]] && break
  sleep 1
done
echo "  Deploy to allowed namespace ($E2E_NS) -> $ST"
[[ "$ST" == "SUCCEEDED" ]] || { gdl pipeline status "$EXEC_ID"; exit 1; }

# 4. Negative test: attempt deploy to FORBIDDEN namespace `kube-system`
cat >/tmp/pipe-forbidden.json <<EOF
{
  "application": "${APP}",
  "name": "Deploy to Forbidden NS",
  "stages": [
    {
      "refId": "1",
      "type": "deployManifest",
      "name": "Forbidden Deploy",
      "config": {
        "account": "${ACCOUNT}",
        "namespaceOverride": "kube-system",
        "manifests": [
          {
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": { "name": "evil-svc", "namespace": "kube-system" },
            "spec": { "ports": [{ "port": 80, "targetPort": 80 }] }
          }
        ]
      }
    }
  ]
}
EOF
gdl pipeline save /tmp/pipe-forbidden.json >/dev/null
EXEC_FORB="$(gdl pipeline execute "$APP" "Deploy to Forbidden NS" | jq -r '.ref // .id' | sed 's|^/pipelines/||')"
for _ in $(seq 1 20); do
  ST_FORB="$(gdl pipeline status "$EXEC_FORB" | jq -r '.status')"
  [[ "$ST_FORB" == "SUCCEEDED" || "$ST_FORB" == "TERMINAL" ]] && break
  sleep 1
done
ERR_MSG="$(gdl pipeline status "$EXEC_FORB" | jq -r '.stages[0].error // ""')"
echo "  Deploy to forbidden namespace (kube-system) -> $ST_FORB ($ERR_MSG)"
[[ "$ST_FORB" == "TERMINAL" ]] || { echo "FAIL: expected TERMINAL for forbidden namespace" >&2; exit 1; }
echo "$ERR_MSG" | grep -q "not permitted for account" || { echo "FAIL: expected namespace allowlist error, got: $ERR_MSG" >&2; exit 1; }

# 5. Live Gateway API HTTPRoute Traffic Splitting via Doge pipeline (90/10 -> 0/100)
echo ""
echo "--- Executing Gateway API HTTPRoute Traffic Split Pipeline (90/10 -> 0/100) ---"
cat >/tmp/pipe-gw.json <<EOF
{
  "application": "${APP}",
  "name": "Gateway API Canary Shift",
  "stages": [
    {
      "refId": "1",
      "type": "trafficSplit",
      "name": "Canary 90/10",
      "config": {
        "account": "${ACCOUNT}",
        "namespace": "${E2E_NS}",
        "routeName": "checkout-route",
        "gatewayName": "traefik-gateway",
        "hostname": "checkout.e2e.local",
        "backends": [
          { "name": "checkout-stable", "port": 80, "weight": 90 },
          { "name": "checkout-canary", "port": 80, "weight": 10 }
        ]
      }
    },
    {
      "refId": "2",
      "requisiteStageRefIds": ["1"],
      "type": "trafficSplit",
      "name": "Promote 0/100",
      "config": {
        "account": "${ACCOUNT}",
        "namespace": "${E2E_NS}",
        "routeName": "checkout-route",
        "backends": [
          { "name": "checkout-stable", "port": 80, "weight": 0 },
          { "name": "checkout-canary", "port": 80, "weight": 100 }
        ]
      }
    }
  ]
}
EOF
gdl pipeline save /tmp/pipe-gw.json >/dev/null
EXEC_GW="$(gdl pipeline execute "$APP" "Gateway API Canary Shift" | jq -r '.ref // .id' | sed 's|^/pipelines/||')"
for _ in $(seq 1 20); do
  ST_GW="$(gdl pipeline status "$EXEC_GW" | jq -r '.status')"
  [[ "$ST_GW" == "SUCCEEDED" || "$ST_GW" == "TERMINAL" ]] && break
  sleep 1
done
echo "  Gateway API Traffic Split pipeline -> $ST_GW"
[[ "$ST_GW" == "SUCCEEDED" ]] || { gdl pipeline status "$EXEC_GW"; exit 1; }

echo ""
echo "=================================================================="
echo " Stage 4/4: Post-E2E gdl doctor + /audit/verify + Account Cleanup"
echo "=================================================================="
gdl -o table doctor
AUDIT_VALID="$(gdl audit verify | jq -r '.valid')"
echo "  Audit hash-chain valid: $AUDIT_VALID"
[[ "$AUDIT_VALID" == "true" ]] || exit 1

gdl account delete "$ACCOUNT" >/dev/null
echo "  Deleted temporary account $ACCOUNT"
INPOD

echo ""
echo "=================================================================="
echo " Stage 3/4 Verification: Real Kubernetes HTTPRoute Object"
echo "=================================================================="
ROUTE_JSON="$($KUBECTL get httproute checkout-route -n "$E2E_NS" -o json)"
echo "$ROUTE_JSON" | jq '{apiVersion, kind, name: .metadata.name, namespace: .metadata.namespace, hostnames: .spec.hostnames, backendRefs: .spec.rules[0].backendRefs}'
STABLE_W="$(echo "$ROUTE_JSON" | jq -r '.spec.rules[0].backendRefs[] | select(.name=="checkout-stable") | .weight')"
CANARY_W="$(echo "$ROUTE_JSON" | jq -r '.spec.rules[0].backendRefs[] | select(.name=="checkout-canary") | .weight')"
[[ "$STABLE_W" == "0" && "$CANARY_W" == "100" ]] || { echo "FAIL: expected weights 0/100, got $STABLE_W/$CANARY_W" >&2; exit 1; }

echo ""
echo "PASS: Full v1.1.0 + v0.2.0 Live k3d E2E Suite SUCCEEDED!"
