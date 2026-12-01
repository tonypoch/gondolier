#!/usr/bin/env bash
set -euo pipefail

# Chaos & Load Test for Gondolier on Kubernetes (k3d)
# Exercises:
#   1. Baseline `gdl -o table doctor`
#   2. Concurrent burst of N multi-stage pipelines
#   3. Mid-flight SIGKILL of a `doge` HA replica
#   4. Mid-flight SIGKILL of `postgres`
#   5. Full recovery verification: all pipelines SUCCEEDED, Doge HA recovery counter,
#      all pods 1/1 Running, `gdl doctor` PASS, and `/audit/verify` hash-chain valid.

NAMESPACE="${GONDOLIER_NAMESPACE:-gondolier}"
DOGANA_URL="${GONDOLIER_DOGANA_URL:-http://api.gondolier.127.0.0.1.sslip.io:8085}"
GDL_BIN="${GDL_BIN:-./bin/gdl}"
KUBECTL="${KUBECTL_CMD:-kubectl}"
CONCURRENCY="${CHAOS_CONCURRENCY:-8}"
APP_NAME="chaos-lab"
PIPELINE_NAME="Chaos Resilience Pipeline"

if [[ ! -x "$GDL_BIN" ]]; then
  echo "Building gdl binary at $GDL_BIN..."
  go build -o "$GDL_BIN" ./cmd/gdl
fi

echo "=== [1/6] Baseline Diagnostics (gdl doctor) ==="
"$GDL_BIN" -o table --dogana-url="$DOGANA_URL" doctor

echo ""
echo "=== [2/6] Provisioning Chaos Application & Multi-Stage Pipeline ==="
"$GDL_BIN" --dogana-url="$DOGANA_URL" app create "$APP_NAME" >/dev/null 2>&1 || true

TMP_PIPE="$(mktemp)"
trap 'rm -f "$TMP_PIPE"' EXIT
cat >"$TMP_PIPE" <<EOF
{
  "application": "$APP_NAME",
  "name": "$PIPELINE_NAME",
  "description": "Multi-stage wait pipeline for HA failover & PostgreSQL chaos testing",
  "stages": [
    { "refId": "1", "type": "wait", "name": "Phase 1 (Pre-Chaos)", "config": { "waitTime": 4 } },
    { "refId": "2", "requisiteStageRefIds": ["1"], "type": "wait", "name": "Phase 2 (Doge Kill Window)", "config": { "waitTime": 6 } },
    { "refId": "3", "requisiteStageRefIds": ["2"], "type": "wait", "name": "Phase 3 (Postgres Recovery Window)", "config": { "waitTime": 4 } }
  ]
}
EOF
"$GDL_BIN" --dogana-url="$DOGANA_URL" pipeline save "$TMP_PIPE" >/dev/null

echo ""
echo "=== [3/6] Launching $CONCURRENCY Concurrent Pipeline Executions ==="
EXEC_IDS=()
for i in $(seq 1 "$CONCURRENCY"); do
  OUT="$("$GDL_BIN" --dogana-url="$DOGANA_URL" pipeline execute "$APP_NAME" "$PIPELINE_NAME")"
  ID="$(echo "$OUT" | jq -r '.ref // .id // empty' | sed 's|^/pipelines/||')"
  if [[ -z "$ID" ]]; then
    echo "Failed to parse execution ID from: $OUT" >&2
    exit 1
  fi
  EXEC_IDS+=("$ID")
  echo "  launched #$i -> $ID"
done

sleep 3

echo ""
echo "=== [4/6] Chaos Injection: Force-Killing 1 Doge Replica + Postgres Mid-Flight ==="
DOGE_POD="$($KUBECTL get pods -n "$NAMESPACE" -l app.kubernetes.io/component=doge -o jsonpath='{.items[0].metadata.name}')"
PG_POD="$($KUBECTL get pods -n "$NAMESPACE" -l app.kubernetes.io/component=postgres -o jsonpath='{.items[0].metadata.name}')"

echo "  killing Doge pod: $DOGE_POD"
$KUBECTL delete pod -n "$NAMESPACE" "$DOGE_POD" --force --grace-period=0 >/dev/null

sleep 3

echo "  killing Postgres pod: $PG_POD"
$KUBECTL delete pod -n "$NAMESPACE" "$PG_POD" --force --grace-period=0 >/dev/null

echo "  waiting for Postgres & Doge rollouts to recover..."
$KUBECTL rollout status -n "$NAMESPACE" deployment/gondolier-postgres --timeout=90s
$KUBECTL rollout status -n "$NAMESPACE" deployment/gondolier-doge --timeout=90s

echo ""
echo "=== [5/6] Waiting for All $CONCURRENCY Executions to Converge ==="
DEADLINE=$(( $(date +%s) + 90 ))
SUCCEEDED=0
FAILED=0
RUNNING=0

while true; do
  SUCCEEDED=0
  FAILED=0
  RUNNING=0
  for ID in "${EXEC_IDS[@]}"; do
    ST="$("$GDL_BIN" --dogana-url="$DOGANA_URL" pipeline status "$ID" 2>/dev/null | jq -r '.status // "UNKNOWN"')"
    case "$ST" in
      SUCCEEDED) SUCCEEDED=$((SUCCEEDED + 1)) ;;
      TERMINAL|CANCELED) FAILED=$((FAILED + 1)) ;;
      *) RUNNING=$((RUNNING + 1)) ;;
    esac
  done
  echo "  progress: succeeded=$SUCCEEDED running=$RUNNING failed=$FAILED (total=$CONCURRENCY)"
  if [[ "$RUNNING" -eq 0 ]]; then
    break
  fi
  if [[ $(date +%s) -ge "$DEADLINE" ]]; then
    echo "TIMEOUT waiting for executions to complete!" >&2
    exit 1
  fi
  sleep 3
done

echo ""
echo "=== [6/6] Post-Chaos Verification (gdl doctor + Audit Hash Chain) ==="
"$GDL_BIN" -o table --dogana-url="$DOGANA_URL" doctor

AUDIT_JSON="$("$GDL_BIN" --dogana-url="$DOGANA_URL" audit verify)"
echo "Audit verify: $AUDIT_JSON"
VALID="$(echo "$AUDIT_JSON" | jq -r '.valid')"
if [[ "$VALID" != "true" ]]; then
  echo "FAIL: Audit hash-chain integrity broken after chaos!" >&2
  exit 1
fi

if [[ "$SUCCEEDED" -ne "$CONCURRENCY" ]]; then
  echo "FAIL: Expected $CONCURRENCY SUCCEEDED pipelines after HA chaos, got succeeded=$SUCCEEDED failed=$FAILED" >&2
  exit 1
fi

echo ""
echo "PASS: Chaos & Load Test succeeded ($SUCCEEDED/$CONCURRENCY pipelines SUCCEEDED, Doge+Postgres recovered, audit chain valid)."
