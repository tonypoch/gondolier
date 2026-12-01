# Getting Started with Gondolier

This guide walks you from a fresh Kubernetes cluster to your first automated **canary deployment** managed by **Gondolier Operator**, verified with **`gdl doctor`**, and monitored with Prometheus & Grafana.

## Architecture Overview

Gondolier is composed of **11 zero-dependency Go microservices** (all compiled into one binary) orchestrated in Kubernetes by `gondolier-operator`:

```mermaid
flowchart LR
  User["User / CI / gdl CLI"] --> Ingress["Ingress / TLS"]
  Ingress --> Piazza["Piazza (Web UI :7100)"]
  Ingress --> Dogana["Dogana (API Gateway & OIDC :7101)"]
  Dogana --> Consiglio["Consiglio (RBAC :7108)"]
  Dogana --> Doge["Doge (Pipeline Engine :7102)"]
  Dogana --> Archivio["Archivio (Metadata & Audit :7104)"]
  Doge --> Vaporetto["Vaporetto (K8s Deployer :7103)"]
  Doge --> Vedetta["Vedetta (Canary Judge :7109)"]
  Doge --> Murano["Murano (Manifest Bakery :7107)"]
  Doge --> Campanile["Campanile (Events & Alerts :7105)"]
  Arsenale["Arsenale (Registry Poller :7106)"] --> Campanile
  Ancora["Ancora (GitOps Reconciler :7110)"] --> Doge
  Vedetta --> Prom["Prometheus (:9090)"]
  Archivio --> PG["PostgreSQL (:5432)"]
  Doge --> PG
```

---

## 1. Install Gondolier Operator

Install the operator from the official OCI Helm chart:

```bash
helm install gondolier-operator \
  oci://ghcr.io/tonypoch/charts/gondolier-operator \
  --version 0.1.2 \
  --namespace gondolier-system \
  --create-namespace
```

Verify the operator is running:

```bash
kubectl get pods -n gondolier-system
```

---

## 2. Provision a `GondolierPlatform`

Create a namespace and apply a `GondolierPlatform` custom resource with HA `doge` (2 replicas), PostgreSQL, Prometheus, scheduled backups, and Ingress:

```bash
kubectl create namespace gondolier

kubectl apply -n gondolier -f - <<'EOF'
apiVersion: gondolier.io/v1alpha1
kind: GondolierPlatform
metadata:
  name: gondolier
spec:
  image:
    repository: ghcr.io/tonypoch/gondolier
    tag: "1.0.1"
  replicas:
    doge: 2
  postgresql:
    enabled: true
    persistence:
      enabled: true
      size: 2Gi
  prometheus:
    enabled: true
  backup:
    enabled: true
    schedule: "0 2 * * *"
  ingress:
    enabled: true
    className: traefik
    uiHost: gondolier.127.0.0.1.sslip.io
    apiHost: api.gondolier.127.0.0.1.sslip.io
EOF
```

Wait until all 11 microservices report ready:

```bash
kubectl get gondolierplatforms -n gondolier -w
# NAME        PHASE   READY   AGE
# gondolier   Ready   11/11   45s
```

---

## 3. Configure `gdl` CLI & Run `gdl doctor`

Save a local CLI context (stored at `~/.gondolier/config.json` with `0600` permissions) and run diagnostics:

```bash
gdl config set-context local \
  --url=http://api.gondolier.127.0.0.1.sslip.io:8085 \
  --user=admin

gdl -o table doctor
```

Expected output:

```text
CHECK           STATUS  LATENCY  DETAIL
cli_config      PASS    0ms      ~/.gondolier/config.json permissions 0600 OK
dogana_health   PASS    4ms      reachable at http://api.gondolier.127.0.0.1.sslip.io:8085 (status=UP)
microservices   PASS    12ms     11/11 services UP
audit_chain     PASS    6ms      hash chain intact (total=..., lastSeq=...)
cloud_accounts  PASS    5ms      1 account(s): k8s-local
canary_configs  PASS    4ms      ... canary config(s) registered

Summary: 6 passed, 0 warnings, 0 failed
```

---

## 4. Scaffold & Execute Your First Canary Pipeline

Use `gdl init` to generate a ready-to-apply application and canary pipeline:

```mermaid
flowchart LR
  S1["1. Deploy Canary (Vaporetto)"] --> S2["2. Vedetta Canary Judge (Prometheus)"]
  S2 --> S3["3. Manual Judgment (Approval)"]
  S3 --> S4["4. Promote Production (Vaporetto)"]
```

```bash
gdl -o table init \
  --app=checkout \
  --image=nginx:1.27-alpine \
  --namespace=default \
  --template=canary \
  --dir=./checkout-cd
```

Register the application, save the pipeline, and trigger an execution:

```bash
gdl app create checkout
gdl pipeline save ./checkout-cd/pipeline.json
gdl pipeline execute checkout "Canary Release"
```

Inspect execution status, stream live stage logs, and verify the tamper-evident audit chain:

```bash
gdl -o table pipeline status <execution-id>
gdl -o table pipeline logs <execution-id> <stage-id> --follow
gdl audit verify
```

---

## 5. Observability & SRE Alerts

When installing via the Helm chart (`charts/gondolier`), enable Prometheus Operator `ServiceMonitor`, `PrometheusRule` (11 availability & SLO alerts), and the 12-panel Grafana SRE dashboard:

```bash
helm upgrade --install gondolier oci://ghcr.io/tonypoch/charts/gondolier \
  --namespace gondolier --create-namespace \
  --set monitoring.serviceMonitor.enabled=true \
  --set monitoring.prometheusRule.enabled=true \
  --set monitoring.grafanaDashboard.enabled=true
```

Key SRE alerts included out of the box:
- `GondolierServiceDown` / `GondolierServiceCountDegraded`
- `GondolierHighHTTP5xxRate` / `GondolierHighHTTPLatency` (>500ms avg)
- `GondolierVaporettoErrors` (Kubernetes deployer 5xx)
- `GondolierPipelineSuccessSLOBreach` (<90% success ratio over 30m)
- `GondolierDogeRecoverySpike` (HA pod failover / recovery spikes)
- `GondolierBackupCronJobFailed`
