#!/usr/bin/env bash
set -euo pipefail

DOGANA="${GONDOLIER_DOGANA_URL:-http://dogana:7101}"
PIAZZA="${GONDOLIER_PIAZZA_URL:-http://piazza:7100}"
SINK="${WEBHOOK_SINK_URL:-http://webhook-sink:9999/notify}"

echo "[e2e] 1. Checking all 10 backend services via Dogana /system/services..."
SVCS=$(curl -sf "${DOGANA}/system/services")
DOWN_COUNT=$(echo "${SVCS}" | jq '[.[] | select(.status != "UP")] | length')
if [[ "${DOWN_COUNT}" != "0" ]]; then
  echo "[e2e] ERROR: some services are DOWN:"
  echo "${SVCS}" | jq .
  exit 1
fi
echo "[e2e] All 10 backend services are UP."

echo "[e2e] 2. Verifying Piazza UI & API reverse proxy..."
curl -sf "${PIAZZA}/" | grep -q "GONDOLIER"
curl -sf "${PIAZZA}/api/version" | jq -e '.name == "gondolier"' >/dev/null

echo "[e2e] 3. Creating application 'compose-e2e' via CLI..."
gondolier cli app create compose-e2e e2e@gondolier.local >/dev/null

echo "[e2e] 4. Saving multi-stage pipeline (Bake -> Red/Black Deploy -> Canary -> Webhook)..."
cat <<EOF >/tmp/pipeline.json
{
  "name": "Compose E2E Pipeline",
  "application": "compose-e2e",
  "notifications": [
    {
      "type": "webhook",
      "address": "${SINK}",
      "level": "pipeline",
      "when": ["pipeline.complete"]
    }
  ],
  "stages": [
    {
      "refId": "1",
      "type": "bake",
      "name": "Bake Image",
      "config": { "package": "compose-e2e", "baseOs": "ubuntu-24.04", "region": "us-east-1" }
    },
    {
      "refId": "2",
      "requisiteStageRefIds": ["1"],
      "type": "deploy",
      "name": "Deploy Staging",
      "config": {
        "stack": "staging",
        "account": "local-dev",
        "region": "us-east-1",
        "strategy": "redblack",
        "desired": 2,
        "image": "\${ #stage('Bake Image')['outputs']['imageName'] }"
      }
    },
    {
      "refId": "3",
      "requisiteStageRefIds": ["2"],
      "type": "vedettaCanary",
      "name": "Canary Check",
      "config": { "passThreshold": 75, "marginalThreshold": 50 }
    }
  ]
}
EOF
gondolier cli pipeline save /tmp/pipeline.json >/dev/null

echo "[e2e] 5. Triggering pipeline execution..."
EXEC_ID=$(gondolier cli pipeline execute compose-e2e "Compose E2E Pipeline" | jq -r '.id')
echo "[e2e] Started execution ${EXEC_ID}, polling status..."

for _ in $(seq 1 30); do
  STATUS=$(gondolier cli pipeline status "${EXEC_ID}" | jq -r '.status')
  if [[ "${STATUS}" == "SUCCEEDED" ]]; then
    break
  fi
  if [[ "${STATUS}" == "TERMINAL" || "${STATUS}" == "CANCELED" ]]; then
    echo "[e2e] ERROR: pipeline failed with ${STATUS}"
    gondolier cli pipeline status "${EXEC_ID}"
    exit 1
  fi
  sleep 0.5
done

FINAL=$(gondolier cli pipeline status "${EXEC_ID}" | jq -r '.status')
[[ "${FINAL}" == "SUCCEEDED" ]] || { echo "[e2e] Timed out waiting for SUCCEEDED (got ${FINAL})"; exit 1; }

echo "[e2e] 6. Verifying deployed server group in Vaporetto..."
SG_COUNT=$(curl -sf "${DOGANA}/applications/compose-e2e/serverGroups" | jq 'length')
[[ "${SG_COUNT}" -ge 1 ]] || { echo "[e2e] Expected >=1 server group, got ${SG_COUNT}"; exit 1; }

echo "[e2e] 7. Testing Ancora Managed Delivery reconciliation..."
curl -sf -X POST "${DOGANA}/managed/delivery-configs" -H "Content-Type: application/json" -d '{
  "name": "compose-e2e-gitops",
  "application": "compose-e2e",
  "environments": [{
    "name": "prod",
    "resources": [{
      "kind": "local/cluster@v1",
      "metadata": {"name": "prod-cluster"},
      "spec": {"account": "local-dev", "region": "us-east-1", "stack": "prod", "image": "compose-e2e:v1", "desired": 3}
    }]
  }]
}' >/dev/null
ACTIONS=$(gondolier cli delivery reconcile | jq '.actions | length')
[[ "${ACTIONS}" -ge 1 ]] || { echo "[e2e] Expected Ancora actuation"; exit 1; }

echo "[e2e] SUCCESS: Full distributed 11-microservice Docker Compose E2E test passed!"
