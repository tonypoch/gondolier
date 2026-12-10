#!/usr/bin/env bash
set -euo pipefail

# Gondolier v1.2.0 High-Availability (HA) & Chaos E2E Test Suite on k3d
# Verifies:
#   Stage 1: HA topology (dogana >= 2, doge >= 2) & PostgreSQL schema migrations v1..v5
#   Stage 2: Multi-replica Dogana concurrent audit hash-chain under load + mid-flight Dogana SIGKILL
#   Stage 3: Multi-replica Doge pipeline HA failover (4 concurrent pipelines) + mid-flight Doge & Postgres SIGKILL
#   Stage 4: Live Piazza v1.2 UI (strict CSP) + W3C traceparent propagation + final /audit/verify

KUBECTL="${KUBECTL_CMD:-docker exec k3d-gondolier-lab-server-0 kubectl}"
NAMESPACE="${GONDOLIER_NAMESPACE:-gondolier}"
INGRESS_IP="${INGRESS_IP:-172.23.0.2}"
API_HOST="${API_HOST:-api.gondolier.127.0.0.1.sslip.io}" # gitleaks:allow
UI_HOST="${UI_HOST:-gondolier.127.0.0.1.sslip.io}"
HA_APP="ha-e2e-app"

AUTH_TOKEN="$($KUBECTL -n "$NAMESPACE" get secret gondolier-secrets -o jsonpath='{.data.GONDOLIER_AUTH_TOKEN}' | base64 -d)"
PG_POD="$($KUBECTL -n "$NAMESPACE" get pods -l app.kubernetes.io/component=postgres -o jsonpath='{.items[0].metadata.name}')"

api_call() {
  local method="$1" path="$2" body="${3:-}"
  if [ -n "$body" ]; then
    curl -fsS -X "$method" \
      -H "Host: $API_HOST" \
      -H "Authorization: Bearer $AUTH_TOKEN" \
      -H "X-GONDOLIER-USER: admin" \
      -H "Content-Type: application/json" \
      -d "$body" \
      "http://${INGRESS_IP}${path}"
  else
    curl -fsS -X "$method" \
      -H "Host: $API_HOST" \
      -H "Authorization: Bearer $AUTH_TOKEN" \
      -H "X-GONDOLIER-USER: admin" \
      "http://${INGRESS_IP}${path}"
  fi
}

echo "=================================================================="
echo " Stage 1/4: HA Topology & PostgreSQL Schema Migrations (v1..v5)"
echo "=================================================================="
DOGANA_READY="$($KUBECTL -n "$NAMESPACE" get deploy gondolier-dogana -o jsonpath='{.status.readyReplicas}')"
DOGE_READY="$($KUBECTL -n "$NAMESPACE" get deploy gondolier-doge -o jsonpath='{.status.readyReplicas}')"
echo "  dogana readyReplicas=${DOGANA_READY:-0}, doge readyReplicas=${DOGE_READY:-0}"
if [ "${DOGANA_READY:-0}" -lt 2 ] || [ "${DOGE_READY:-0}" -lt 2 ]; then
  echo "FAIL: HA E2E requires at least 2 ready replicas for both dogana and doge" >&2
  exit 1
fi

MIG_COUNT="$($KUBECTL -n "$NAMESPACE" exec "$PG_POD" -- psql -tAc "SELECT count(*) FROM gondolier_schema_migrations WHERE version IN (1,2,3,4,5);" -U gondolier -d gondolier | tr -d '[:space:]')"
echo "  PostgreSQL schema migrations applied: ${MIG_COUNT}/5"
if [ "$MIG_COUNT" != "5" ]; then
  echo "FAIL: expected 5 schema migrations (v1..v5), got $MIG_COUNT" >&2
  exit 1
fi
echo "PASS: Stage 1"

echo ""
echo "=================================================================="
echo " Stage 2/4: Multi-Replica Dogana Audit Hash Chain + Pod SIGKILL"
echo "=================================================================="
# Start from a clean audit chain to assert 100% contiguous seq 1..N across replicas + chaos.
$KUBECTL -n "$NAMESPACE" exec "$PG_POD" -- psql -U gondolier -d gondolier -q -c \
  "DELETE FROM gondolier_kv WHERE namespace = 'dogana/audit.json'; DELETE FROM gondolier_audit_head;"

DOGANA_VICTIM="$($KUBECTL -n "$NAMESPACE" get pods -l app.kubernetes.io/component=dogana -o jsonpath='{.items[0].metadata.name}')"
echo "  Firing 160 concurrent requests across 2 Dogana replicas while SIGKILLing ${DOGANA_VICTIM}..."

python3 - "$INGRESS_IP" "$API_HOST" <<'PYEOF' &
import concurrent.futures, sys, urllib.request
ip, host = sys.argv[1], sys.argv[2]
def hit(_):
    req = urllib.request.Request(f"http://{ip}/applications", headers={"Host": host})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
    except Exception:
        return 0
with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
    codes = list(ex.map(hit, range(160)))
print(f"  Burst complete: 401={codes.count(401)}, transient_err={codes.count(0)}, other={len(codes)-codes.count(401)-codes.count(0)}")
PYEOF
BURST_PID=$!

sleep 0.3
$KUBECTL -n "$NAMESPACE" delete pod "$DOGANA_VICTIM" --grace-period=0 --force >/dev/null 2>&1 || true
wait "$BURST_PID"

echo "  Waiting for Dogana deployment to recover 2/2 ready replicas..."
$KUBECTL -n "$NAMESPACE" rollout status deployment/gondolier-dogana --timeout=60s >/dev/null

CHAIN_STATS="$($KUBECTL -n "$NAMESPACE" exec "$PG_POD" -- psql -tA -U gondolier -d gondolier -c "
WITH ordered AS (
  SELECT (payload->>'seq')::bigint AS seq,
         payload->>'prevHash' AS prev_hash,
         LAG(payload->>'hash') OVER (ORDER BY (payload->>'seq')::bigint) AS expected_prev
  FROM gondolier_kv WHERE namespace = 'dogana/audit.json'
)
SELECT count(*),
       count(DISTINCT seq),
       COALESCE(max(seq), 0),
       count(*) FILTER (WHERE seq > 1 AND prev_hash <> expected_prev)
FROM ordered;
" | tr -d '\r')"
echo "  PostgreSQL audit stats (total|distinct_seq|max_seq|broken_links): ${CHAIN_STATS}"
IFS='|' read -r TOTAL_ROWS DIST_SEQ MAX_SEQ BROKEN_LINKS <<< "$CHAIN_STATS"
if [ "$TOTAL_ROWS" -lt 100 ] || [ "$DIST_SEQ" != "$TOTAL_ROWS" ] || [ "$MAX_SEQ" != "$TOTAL_ROWS" ] || [ "$BROKEN_LINKS" != "0" ]; then
  echo "FAIL: audit chain integrity check failed ($CHAIN_STATS)" >&2
  exit 1
fi

VERIFY_JSON="$(api_call GET /audit/verify)"
echo "  Live GET /audit/verify -> ${VERIFY_JSON}"
echo "$VERIFY_JSON" | grep -q '"valid":true' || { echo "FAIL: /audit/verify returned invalid" >&2; exit 1; }
echo "PASS: Stage 2"

echo ""
echo "=================================================================="
echo " Stage 3/4: Doge HA Pipeline Failover + Doge & Postgres SIGKILL"
echo "=================================================================="
api_call POST /applications "{\"name\":\"${HA_APP}\",\"email\":\"ha@gondolier.local\",\"description\":\"HA chaos E2E app\"}" >/dev/null

PIPE_PAYLOAD="$(cat <<EOF
{
  "name": "ha-chaos-pipeline",
  "application": "${HA_APP}",
  "stages": [
    {
      "refId": "1",
      "type": "wait",
      "name": "HA Hold Window",
      "config": {"waitTime": 6}
    },
    {
      "refId": "2",
      "requisiteStageRefIds": ["1"],
      "type": "checkPreconditions",
      "name": "Verify Post-Failover State",
      "config": {
        "preconditions": [
          {"type": "expression", "context": {"expression": "true"}}
        ]
      }
    }
  ]
}
EOF
)"
api_call POST /pipelines "$PIPE_PAYLOAD" >/dev/null

EXEC_IDS=()
for i in 1 2 3 4; do
  resp="$(api_call POST "/pipelines/${HA_APP}/ha-chaos-pipeline" "{\"parameters\":{\"run\":\"${i}\"}}")"
  eid="$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(d.get("id") or d.get("ref","").rsplit("/",1)[-1])' "$resp")"
  EXEC_IDS+=("$eid")
  echo "  Launched execution #${i}: ${eid}"
done

sleep 1.5
DOGE_VICTIM="$($KUBECTL -n "$NAMESPACE" get pods -l app.kubernetes.io/component=doge -o jsonpath='{.items[0].metadata.name}')"
echo "  SIGKILLing Doge replica ${DOGE_VICTIM} mid-flight..."
$KUBECTL -n "$NAMESPACE" delete pod "$DOGE_VICTIM" --grace-period=0 --force >/dev/null 2>&1 || true

sleep 1.5
echo "  SIGKILLing PostgreSQL pod ${PG_POD} mid-flight..."
$KUBECTL -n "$NAMESPACE" delete pod "$PG_POD" --grace-period=0 --force >/dev/null 2>&1 || true

echo "  Waiting for PostgreSQL and Doge 2/2 recovery..."
$KUBECTL -n "$NAMESPACE" rollout status deployment/gondolier-postgres --timeout=90s >/dev/null
$KUBECTL -n "$NAMESPACE" rollout status deployment/gondolier-doge --timeout=90s >/dev/null

echo "  Polling all 4 executions for SUCCEEDED..."
SUCCEEDED=0
for attempt in $(seq 1 45); do
  SUCCEEDED=0
  FAILED=0
  for eid in "${EXEC_IDS[@]}"; do
    st="$(api_call GET "/pipelines/${eid}" 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin).get("status","UNKNOWN"))' 2>/dev/null || echo "POLL_ERR")"
    if [ "$st" = "SUCCEEDED" ]; then
      SUCCEEDED=$((SUCCEEDED + 1))
    elif [ "$st" = "TERMINAL" ] || [ "$st" = "CANCELED" ] || [ "$st" = "STOPPED" ]; then
      FAILED=$((FAILED + 1))
    fi
  done
  if [ "$SUCCEEDED" = "4" ] || [ "$FAILED" -gt 0 ]; then
    break
  fi
  sleep 2
done

echo "  Final pipeline results: SUCCEEDED=${SUCCEEDED}/4, FAILED=${FAILED:-0}"
if [ "$SUCCEEDED" != "4" ]; then
  for eid in "${EXEC_IDS[@]}"; do
    echo "    ${eid}: $(api_call GET "/pipelines/${eid}" 2>/dev/null || true)"
  done
  echo "FAIL: expected 4/4 pipelines SUCCEEDED after Doge + Postgres SIGKILL" >&2
  exit 1
fi
echo "PASS: Stage 3"

echo ""
echo "=================================================================="
echo " Stage 4/4: Piazza v1.2 UI + W3C Traceparent + Final Audit Verify"
echo "=================================================================="
UI_HEADERS="$(curl -fsSI -H "Host: $UI_HOST" "http://${INGRESS_IP}/")"
UI_HTML="$(curl -fsS -H "Host: $UI_HOST" "http://${INGRESS_IP}/")"
echo "$UI_HEADERS" | grep -qi "script-src 'self'" || { echo "FAIL: missing strict Piazza CSP" >&2; exit 1; }
for token in gdlAccountsPanel gdlGatewayPanel gdlAuditVerifyBadge; do
  echo "$UI_HTML" | grep -q "$token" || { echo "FAIL: Piazza HTML missing $token" >&2; exit 1; }
done
echo "  Piazza v1.2 UI tokens & strict CSP verified"

TEST_TRACE_ID="4bf92f3577b34da6a3ce929d0e0e4736"
TEST_SPAN_ID="00f067aa0ba902b7"
OUT_TP="$(curl -fsSI \
  -H "Host: $API_HOST" \
  -H "Traceparent: 00-${TEST_TRACE_ID}-${TEST_SPAN_ID}-01" \
  "http://${INGRESS_IP}/health" | awk -F': ' 'tolower($1)=="traceparent" {gsub(/\r/,"",$2); print $2}')"
echo "  W3C Traceparent echoed: ${OUT_TP}"
if [[ "$OUT_TP" != 00-${TEST_TRACE_ID}-*-01 ]] || [[ "$OUT_TP" == "00-${TEST_TRACE_ID}-${TEST_SPAN_ID}-01" ]]; then
  echo "FAIL: expected preserved traceId with new child spanId, got ${OUT_TP}" >&2
  exit 1
fi

FINAL_VERIFY="$(api_call GET /audit/verify)"
echo "  Final GET /audit/verify -> ${FINAL_VERIFY}"
echo "$FINAL_VERIFY" | grep -q '"valid":true' || { echo "FAIL: final /audit/verify returned invalid" >&2; exit 1; }
FINAL_TOTAL="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1]).get("total",0))' "$FINAL_VERIFY")"
if [ "$FINAL_TOTAL" -lt "$TOTAL_ROWS" ]; then
  echo "FAIL: expected final /audit/verify total >= ${TOTAL_ROWS} right after Postgres failover, got ${FINAL_TOTAL}" >&2
  exit 1
fi
echo "PASS: Stage 4"

echo ""
echo "=================================================================="
echo " ALL 4 HA E2E STAGES PASSED ON k3d-gondolier-lab (v1.2.0)"
echo "=================================================================="
