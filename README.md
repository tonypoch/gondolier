<img src="./docs/assets/gondolier-icon.jpg" width="96" align="right" alt="Gondolier logo" />

# Gondolier Continuous Delivery Platform

[![CI](https://github.com/tonypoch/gondolier/actions/workflows/ci.yml/badge.svg)](https://github.com/tonypoch/gondolier/actions/workflows/ci.yml)
[![Security](https://github.com/tonypoch/gondolier/actions/workflows/security.yml/badge.svg)](https://github.com/tonypoch/gondolier/actions/workflows/security.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/tonypoch/gondolier/badge)](https://scorecard.dev/viewer/?uri=github.com/tonypoch/gondolier)
[![Release](https://img.shields.io/github/v/release/tonypoch/gondolier)](https://github.com/tonypoch/gondolier/releases/latest)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](./LICENSE)

### Quick Install (GHCR / OCI)

- **60-Second k3d Quickstart:**
  ```bash
  curl -fsSL https://raw.githubusercontent.com/tonypoch/gondolier/main/scripts/quickstart-k3d.sh | bash
  ```
- **Helm Chart (OCI):**
  ```bash
  helm upgrade --install gondolier oci://ghcr.io/tonypoch/charts/gondolier \
    --version 1.2.0 -n gondolier --create-namespace
  ```
- **Container Image (multi-arch `linux/amd64,linux/arm64`, Trivy-verified & Cosign-signed):**
  ```bash
  docker pull ghcr.io/tonypoch/gondolier:1.2.0
  ```
- **Standalone CLI (`gdl`) & Server Binaries:** Download prebuilt archives and SPDX SBOMs from [GitHub Releases](https://github.com/tonypoch/gondolier/releases).
- **Kubernetes Operator:** See [tonypoch/gondolier-operator](https://github.com/tonypoch/gondolier-operator) for declarative `GondolierPlatform` CR lifecycle management.
- **Guides, Security & Contributing:** Start with [docs/getting-started.md](docs/getting-started.md), [SECURITY.md](SECURITY.md), and [CONTRIBUTING.md](CONTRIBUTING.md).

## 1. Description

### 1.1 Purpose
Gondolier is an open-source platform for continuous delivery. Gondolier is written in the Go language and uses a microservice architecture. The platform uses only the Go standard library at runtime. It requires no external Go packages.

Gondolier runs in two modes. In single-binary mode, one process starts all eleven services. In distributed mode, each service runs in a separate container or Kubernetes pod.

### 1.2 System Architecture
Gondolier contains eleven microservices and one shared library (`fondamenta`). Table 1 lists each component, its default port, and its function.

| Component | Default Port | Function |
| --- | --- | --- |
| `piazza` | `7100` | Provides the visual pipeline builder, SSE live updates, and light/dark themes. |
| `dogana` | `7101` | Routes API calls, streams SSE events, and verifies OIDC/OAuth2 tokens. |
| `doge` | `7102` | Executes pipeline stages in parallel, evaluates pipeline expressions, and recovers interrupted runs. |
| `vaporetto` | `7103` | Syncs live Kubernetes resources through the K8s API and manages server groups. |
| `archivio` | `7104` | Stores applications, pipelines, projects, and revision history. |
| `campanile` | `7105` | Processes events, runs cron schedules, and sends notifications. |
| `arsenale` | `7106` | Polls Docker Registry v2 APIs, runs CI builds, and tracks software artifacts. |
| `murano` | `7107` | Builds machine images and renders manifests with `helm` and `kustomize`. |
| `consiglio` | `7108` | Evaluates role permissions for applications and cloud accounts. |
| `vedetta` | `7109` | Queries Prometheus metrics and runs the Mann-Whitney U canary test. |
| `ancora` | `7110` | Compares desired environment specs with active infrastructure and fixes drift. |
| `fondamenta` | — | Provides shared models, PostgreSQL and file storage, HTTP clients, and pipeline expressions. |

### 1.3 Persistence and Crash Recovery
Gondolier stores state in local JSON files by default. Set `GONDOLIER_POSTGRES_URL` to store all service data and revision history in PostgreSQL. Multiple Doge replicas coordinate active executions with distributed leases in PostgreSQL. If a Doge pod stops, another replica acquires the expired lease and resumes the pipeline.

---

## 2. Procedures

### 2.1 Build the Binary
1. Open a terminal in the project root directory.
2. Compile the `gondolier` binary:
   ```bash
   make build
   ```
3. Verify the binary version:
   ```bash
   ./bin/gondolier version
   ```

### 2.2 Start the Platform in Single-Binary Mode
1. Start all eleven services with sample data:
   ```bash
   ./bin/gondolier serve --seed
   ```
2. Open `http://127.0.0.1:7100` in a web browser to view the Piazza interface.
3. Click the theme button in the top bar to switch between light and dark themes.
4. Check the health of all backend services with the CLI:
   ```bash
   ./bin/gondolier cli health
   ```

> **NOTE:** If you specify `--host <ip>`, Gondolier updates the internal URLs for all microservices automatically.

### 2.3 Run Operations with the CLI
1. List all registered applications:
   ```bash
   ./bin/gondolier cli app list
   ```
2. Create a new application:
   ```bash
   ./bin/gondolier cli app create payments ops@example.com
   ```
3. Start a pipeline execution:
   ```bash
   ./bin/gondolier cli pipeline execute gondolier-demo "Bake, Deploy & Canary"
   ```
4. Check the status of an execution:
   ```bash
   ./bin/gondolier cli pipeline status <execution-id>
   ```
5. Approve a manual judgment stage:
   ```bash
   ./bin/gondolier cli pipeline approve <execution-id> <stage-id>
   ```

### 2.4 Run Distributed Tests with Docker Compose
1. Start all eleven containers in the background:
   ```bash
   make compose-up
   ```
2. Run the automated end-to-end test suite in an isolated network:
   ```bash
   make compose-test
   ```
3. Stop the containers and remove the test volumes:
   ```bash
   make compose-down
   ```

### 2.5 Deploy to Kubernetes with Helm
> **NOTE:** The Helm chart is in `charts/gondolier`. See [`charts/gondolier/README.md`](./charts/gondolier/README.md) for chart parameters.

1. Install the chart with the development configuration:
   ```bash
   helm upgrade --install gondolier ./charts/gondolier \
     -n gondolier --create-namespace \
     -f ./charts/gondolier/values-dev.yaml
   ```
2. Verify all service connections inside the cluster:
   ```bash
   helm test gondolier -n gondolier
   ```

### 2.6 Run Code Checks and Unit Tests
1. Run the Go static analyzer:
   ```bash
   make vet
   ```
2. Run all unit and integration tests with the race detector:
   ```bash
   make test
   ```

---

## 3. Security

### 3.1 Security Architecture
Gondolier enforces security controls across all microservices:

- **Authorization (RBAC):** Dogana enforces an explicit permission policy on every route by default (`GONDOLIER_CONSIGLIO_ENABLED=true`). Unmapped non-public routes return `403 Forbidden`. List endpoints remove applications and cloud accounts that the user cannot read. Dogana ignores client-supplied `X-GONDOLIER-USER` headers unless the request comes from an authenticated OIDC session, a valid Bearer token, a verified mTLS peer certificate, or explicit `GONDOLIER_TRUST_USER_HEADER=true`.
- **Audit Logging:** Dogana records all mutating requests (`POST`, `PUT`, `PATCH`, `DELETE`) and authentication events (login, logout, denied requests) to an append-only store (file or PostgreSQL) and to structured logs. Audit records exclude request bodies and secrets. Administrators query records with `GET /audit?app=<name>&user=<user>&since=<rfc3339-or-ms>`.
- **SSRF and Egress Protection:** Outbound HTTP clients in Doge (`webhook` stage), Arsenale (Docker Registry v2 poller and build masters), and Vedetta (Prometheus queries) validate resolved IP addresses at socket connect time. Connections to loopback, link-local (including `169.254.169.254`), private, CGNAT, multicast, unspecified, and IPv6 equivalents fail by default. Only `http` and `https` schemes are allowed. Redirects are re-validated and capped.
- **Service-to-Service TLS and mTLS:** Set `GONDOLIER_TLS_CERT_FILE`, `GONDOLIER_TLS_KEY_FILE`, and `GONDOLIER_TLS_CA_FILE` to serve HTTPS with TLS 1.2 minimum and automatic certificate hot-reload. Set `GONDOLIER_TLS_CLIENT_AUTH=require` to enforce mutual TLS between services. Single-binary `serve` mode uses plain HTTP by default.
- **HTTP Hardening:** All services send `Content-Security-Policy`, `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy`, and `Strict-Transport-Security` (over HTTPS). CORS allows only origins listed in `GONDOLIER_CORS_ALLOWED_ORIGINS` and never sends `*` with credentials. Cookie-authenticated mutating requests require either a matching `Origin` header or a double-submit `X-CSRF-Token` header matching the `gondolier_csrf` cookie. Authentication routes (`/auth/*`) enforce per-IP token-bucket rate limiting.

### 3.2 Security Configuration Parameters
Table 2 lists the environment variables that control platform security.

| Environment Variable | Default | Description |
| --- | --- | --- |
| `GONDOLIER_CONSIGLIO_ENABLED` | `true` | Enforces RBAC route policies in Dogana through Consiglio. |
| `GONDOLIER_AUTH_ENABLED` | `false` | Requires authentication on all non-public Dogana routes. |
| `GONDOLIER_AUTH_TOKEN` | — | Static Bearer token for automation and CLI access (store in a Secret). |
| `GONDOLIER_TRUST_USER_HEADER` | `false` | Trusts `X-GONDOLIER-USER` from unauthenticated callers. Use only behind a trusted proxy or in local development. |
| `GONDOLIER_ANONYMOUS_ROLE` | `developers` | Role assigned to unauthenticated callers in Consiglio (`admin`, `none`, or comma-separated roles). |
| `GONDOLIER_SESSION_SECRET` | — | HMAC signing key for OIDC session cookies (store in a Secret). |
| `GONDOLIER_AUDIT_RETENTION_DAYS` | `30` | Number of days to keep audit records before automatic pruning. |
| `GONDOLIER_CORS_ALLOWED_ORIGINS` | — | Comma-separated list of allowed CORS origins (for example `https://cd.example.com`). |
| `GONDOLIER_MAX_BODY_BYTES` | `10485760` | Maximum HTTP request body size in bytes (10 MiB default). |
| `GONDOLIER_AUTH_RATE_LIMIT` | `60` | Maximum requests per minute per client IP on `/auth/*` endpoints. |
| `GONDOLIER_AUTH_RATE_BURST` | `20` | Burst capacity for `/auth/*` token-bucket rate limiting. |
| `GONDOLIER_EGRESS_ALLOW_CIDRS` | — | Comma-separated CIDR blocks permitted for outbound webhook, registry, or Prometheus calls. |
| `GONDOLIER_EGRESS_ALLOW_HOSTS` | — | Comma-separated hostnames (or `*.domain`) permitted for outbound egress calls. |
| `GONDOLIER_TLS_CERT_FILE` | — | Path to the PEM-encoded TLS server/client certificate (hot-reloaded on change). |
| `GONDOLIER_TLS_KEY_FILE` | — | Path to the PEM-encoded TLS private key (hot-reloaded on change). |
| `GONDOLIER_TLS_CA_FILE` | — | Path to the PEM-encoded CA bundle used to verify peer and server certificates. |
| `GONDOLIER_TLS_CLIENT_AUTH` | `none` | Client certificate verification mode: `none`, `request`, or `require`. |
| `GONDOLIER_ENCRYPTION_KEY` | — | Master key for AES-256-GCM at-rest encryption of cloud account secrets in Vaporetto (store in a Secret). |
| `GONDOLIER_ENCRYPTION_OLD_KEYS` | — | Comma-separated previous master keys for zero-downtime decryption during key rotation. |
| `GONDOLIER_INTERNAL_AUTH_SECRET` | — | Shared HMAC-SHA256 secret signing all internal service-to-service HTTP requests (store in a Secret). |
| `GONDOLIER_MURANO_ALLOW_LOCAL_PATHS` | `false` | Allows `chartPath` host filesystem paths in Murano (disabled by default to prevent host file reads). |
| `GONDOLIER_MURANO_ALLOWED_BASE_DIR` | — | Restricts Murano local `chartPath` to a specific base directory when local paths are enabled. |

### 3.3 Enable TLS / mTLS in Docker Compose
1. Generate a CA certificate and service certificates in a local `./certs` directory (`ca.crt`, `tls.crt`, `tls.key`).
2. Mount `./certs:/etc/gondolier/tls:ro` into each service in an override Compose file.
3. Set `GONDOLIER_TLS_CERT_FILE=/etc/gondolier/tls/tls.crt`, `GONDOLIER_TLS_KEY_FILE=/etc/gondolier/tls/tls.key`, `GONDOLIER_TLS_CA_FILE=/etc/gondolier/tls/ca.crt`, and `GONDOLIER_TLS_CLIENT_AUTH=require`.
4. Change all `GONDOLIER_*_URL` environment variables to `https://` endpoints.

### 3.4 Production Hardening Checklist
1. Set `globalConfig.authEnabled=true` and `globalConfig.consiglioEnabled=true` in Helm values.
2. Keep `globalConfig.trustUserHeader=false` and set `globalConfig.anonymousRole=none`.
3. Configure OIDC SSO and store `GONDOLIER_OIDC_CLIENT_SECRET`, `GONDOLIER_SESSION_SECRET`, and `GONDOLIER_AUTH_TOKEN` in Kubernetes Secrets or an `ExternalSecret` (`externalSecrets.enabled=true`).
4. Set `globalConfig.corsAllowedOrigins` to your exact Piazza UI origin.
5. Enable service-to-service mTLS (`tls.enabled=true`, `tls.clientAuth=require`, `tls.certManager.enabled=true` or `tls.existingSecret`).
6. Enable Kubernetes NetworkPolicy (`networkPolicy.enabled=true`) so only Piazza and Dogana accept external ingress.
7. Run pods as non-root with a read-only root filesystem, `RuntimeDefault` seccomp profile, and all Linux capabilities dropped (enabled by default in the Helm chart).
8. Restrict outbound egress by keeping `GONDOLIER_EGRESS_ALLOW_CIDRS` and `GONDOLIER_EGRESS_ALLOW_HOSTS` minimal.
9. Review audit logs periodically via `GET /audit` or your centralized log collector.

---

## 4. Deployment Strategies and Automatic Rollback

### 4.1 Server-Group Deployment Strategies
`deploy` and `createServerGroup` stages accept a `strategy` field in each cluster configuration. Doge validates the strategy name before it creates a server group and fails the stage if the name is unknown. Table 3 lists the supported strategies.

| Strategy | Behavior | Key Fields |
| --- | --- | --- |
| `none` (or empty) | Creates a new enabled server group and keeps all older groups unchanged. | `desired`, `capacity` |
| `redblack` | Creates and enables the new group, waits for health, disables older groups, and trims excess groups. | `maxRemainingAsgs` (default `2`), `scaleDown`, `delayBeforeDisableSec` |
| `bluegreen` | Creates the new group disabled while the old group serves traffic, checks health, then switches traffic atomically. Keeps the old group disabled for fast rollback. | `delayBeforeCutoverSec`, `manualCutover`, `delayBeforeCleanupSec` |
| `highlander` | Creates the new group, checks health, and destroys all older server groups in the cluster. | `desired` |
| `rollingredblack` | Shifts capacity from the old group to the new group in percentage steps with health checks between steps. | `targetPercentages` (e.g. `[25, 50, 100]`), `delayBetweenStepsSec`, `pauseBetweenSteps`, `maxRemainingAsgs`, `scaleDown` |

Example server-group deploy stage with `bluegreen` and automatic rollback:
```json
{
  "refId": "1",
  "type": "deploy",
  "name": "Deploy Production (Blue/Green)",
  "config": {
    "stack": "prod",
    "account": "local-dev",
    "region": "us-east-1",
    "strategy": "bluegreen",
    "desired": 4,
    "delayBeforeCutoverSec": 5,
    "rollback": {
      "onFailure": true,
      "onCanaryFailure": true
    }
  }
}
```

### 4.2 Kubernetes Manifest Traffic Management
`deployManifest` stages support versioned rollouts when `trafficManagement.enabled` is `true`. Vaporetto appends a `-vNNN` suffix to the workload name, adds the `app.gondolier.io/version` label, waits for workload readiness through the Kubernetes API, switches each listed Service selector to the new version, and updates older versions per strategy (`redblack`, `bluegreen`, `highlander`, or `none`).

| Field | Description |
| --- | --- |
| `trafficManagement.enabled` | Enables versioned workload naming and Service selector switching. |
| `trafficManagement.services` | List of Kubernetes Services to switch (for example, `["service web-svc"]`). |
| `trafficManagement.strategy` | Strategy for older versions: `redblack`, `bluegreen`, `highlander`, or `none`. |
| `trafficManagement.maxRemainingAsgs` | Maximum versioned workloads kept under `redblack` (default `2`). |
| `trafficManagement.scaleDown` | Scales older versioned workloads to `0` replicas when `true`. |
| `trafficManagement.readinessTimeoutSec` | Maximum wait time for workload readiness before cutover (default `30`). |

Example Kubernetes `deployManifest` stage:
```json
{
  "refId": "1",
  "type": "deployManifest",
  "name": "Deploy K8s Blue/Green",
  "config": {
    "account": "k8s-local",
    "namespace": "production",
    "name": "payments",
    "replicas": 3,
    "trafficManagement": {
      "enabled": true,
      "services": ["service payments-svc"],
      "strategy": "bluegreen"
    },
    "rollback": {
      "onCanaryFailure": true
    }
  }
}
```

### 4.3 Automatic and Manual Rollback
Configure automatic rollback on individual deploy stages with `rollback: {"onFailure": true, "onCanaryFailure": true}` or at the pipeline root with `"rollbackOnFailure": true`.

1. Doge persists deployment targets in `execution.context.deployments` so rollback survives Doge crash recovery.
2. When a downstream stage fails (`vedettaCanary`, `checkPreconditions`, or a `manualJudgment` stage with `rollbackOnStop: true`), Doge runs synthetic `rollback` stages (`syntheticStageOwner: "STAGE_AFTER"`) in reverse deployment order.
3. For server groups, Doge invokes Vaporetto `rollbackCluster`. For Kubernetes manifests, Doge invokes Vaporetto `undoRolloutManifest` to restore the previous workload version and switch Service selectors back.
4. Doge marks the execution `TERMINAL` with `"rolledBack": true` and `"rollbackReason"`.

You can also run manual rollback stages with stage types `rollbackCluster` and `undoRolloutManifest`. Downstream pipeline expressions can read `${ deployedServerGroups[0].serverGroup }`, `${ deployedVersion }`, `${ previousServerGroup }`, and `${ previousVersion }`.

---

## 5. Git Triggers, Pipeline-as-Code, Templates, and Expected Artifacts

### 5.1 Git Webhook Triggers
Campanile receives signed webhooks from GitHub, GitLab, and Bitbucket Cloud at `POST /webhooks/git/{provider}`. Campanile also verifies optional HMAC-SHA256 signatures on generic webhooks at `POST /webhooks/webhook/{source}` through the `X-Gondolier-Signature` header (`sha256=<hex>`). All webhook endpoints enforce a payload size limit and per-source rate limit.

| Environment Variable | Service | Purpose |
| --- | --- | --- |
| `GONDOLIER_GIT_GITHUB_SECRET` | `campanile` | HMAC-SHA256 secret for GitHub `X-Hub-Signature-256`. |
| `GONDOLIER_GIT_GITLAB_SECRET` | `campanile` | Shared token for GitLab `X-Gitlab-Token` (constant-time compare). |
| `GONDOLIER_GIT_BITBUCKET_SECRET` | `campanile` | HMAC secret for Bitbucket `X-Hub-Signature`. |
| `GONDOLIER_WEBHOOK_SECRET` | `campanile` | Global HMAC-SHA256 secret for `/webhooks/webhook/{source}`. |
| `GONDOLIER_WEBHOOK_SECRET_<SOURCE>` | `campanile` | Per-source HMAC-SHA256 secret override (uppercase, non-alphanumeric replaced with `_`). |
| `GONDOLIER_WEBHOOK_MAX_BYTES` | `campanile` | Maximum webhook payload size in bytes (default `2097152`). |
| `GONDOLIER_WEBHOOK_RATE_LIMIT` | `campanile` | Maximum webhook requests per minute per source (default `120`). |

Configure a pipeline trigger with `type: "git"` and these JSON fields: `source` (`github`, `gitlab`, `bitbucket`), `project`, `slug`, `branch` (regex), `events` (`push`, `tag`, `pr`), `secretRef` (optional env var name), and `enabled`. Inside stages, use `${ trigger.hash }`, `${ trigger.branch }`, `${ trigger.author }`, and `${ trigger.artifacts }`.

### 5.2 Pipeline-as-Code
Archivio syncs JSON pipeline files from Git repositories (default path `.gondolier/pipelines/`). Synced pipelines set `managedBy: "git"` and `sourceCommit`. Archivio rejects manual edits to Git-managed pipelines with HTTP `409` unless you pass `?force=true`. Removed repository files disable the corresponding pipelines.

| Endpoint | Method | Purpose |
| --- | --- | --- |
| `/pipelineRepos` | `GET`, `POST` | List or register pipeline repositories (`application`, `provider`, `slug`, `branch`, `path`, `tokenRef`). |
| `/pipelineRepos/{id}` | `GET`, `DELETE` | Inspect or delete a pipeline repository. |
| `/pipelineRepos/{id}/sync` | `POST` | Fetch pipeline files from the provider API and upsert them into Archivio. |

1. Export the Git API token environment variable referenced by `tokenRef`.
2. Register the repository with `POST /pipelineRepos`.
3. Trigger a manual sync with `./bin/gondolier cli repo sync <repo-id>`, or push to the configured branch to sync automatically.

### 5.3 Pipeline Templates
Archivio stores versioned pipeline templates with typed variables (`string`, `int`, `bool`, `list`, `object`), stages, triggers, notifications, and expected artifacts. A pipeline sets `type: "templatedPipeline"`, `template: { "id": "...", "version": "..." }`, `variables`, and optional `stageOverrides` (`replace`, `injectBefore`, `injectAfter`, `remove` by `refId`). Doge renders templates at execution start so template updates take effect automatically. Reference template variables in stages as `${ templateVariables.name }`.

| Endpoint | Method | Purpose |
| --- | --- | --- |
| `/pipelineTemplates` | `GET`, `POST` | List or save versioned pipeline templates. |
| `/pipelineTemplates/{id}` | `GET` | Fetch the latest version of a template. |
| `/pipelineTemplates/{id}/{version}` | `GET`, `DELETE` | Fetch or delete a specific template version. |
| `/pipelineTemplates/plan` | `POST` | Render a templated pipeline preview and return validation errors. |

1. Save a template with `./bin/gondolier cli template save template.json`.
2. Preview and validate a templated pipeline with `./bin/gondolier cli template plan pipeline.json`.

### 5.4 Expected Artifacts
Define `expectedArtifacts` on a pipeline (`id`, `displayName`, `matchArtifact`, `useDefaultArtifact`, `defaultArtifact`, `usePriorArtifact`, `required`). At execution start, Doge binds each expected artifact in order: trigger artifacts, prior execution artifact, default artifact. If a required artifact remains unresolved, Doge marks the execution `TERMINAL` with an error message.

Reference bound artifacts in pipeline expressions with `${ #artifact('docker-image').reference }` or `${ trigger.artifacts[0].reference }`. In `deployManifest` and `bakeManifest` stages, set `expectedArtifactId` to substitute container images or pass input artifacts automatically.

---

## 6. Notifications (Campanile)

### 6.1 Supported Channels
Campanile sends pipeline and stage lifecycle notifications through five channel types: `email`, `telegram`, `teams`, `slack`, and `webhook`. Campanile retries temporary delivery errors with exponential backoff and stores the status and error message in the notification history.

### 6.2 Environment Variables
Set credentials through environment variables or Kubernetes Secrets. Do not store tokens or passwords in ConfigMaps.

| Variable | Default | Purpose |
| --- | --- | --- |
| `GONDOLIER_PUBLIC_URL` | `http://127.0.0.1:7100` | Base Piazza URL used in execution and manual judgment approve links. |
| `GONDOLIER_SMTP_HOST` | — | SMTP server hostname for `email` notifications. |
| `GONDOLIER_SMTP_PORT` | `587` | SMTP server port. |
| `GONDOLIER_SMTP_USERNAME` | — | SMTP PLAIN authentication username. |
| `GONDOLIER_SMTP_PASSWORD` | — | SMTP PLAIN authentication password (secret). |
| `GONDOLIER_SMTP_FROM` | `gondolier@localhost` | Sender address for email notifications. |
| `GONDOLIER_SMTP_TLS_MODE` | `starttls` | SMTP TLS mode: `starttls`, `tls`, or `none`. |
| `GONDOLIER_TELEGRAM_BOT_TOKEN` | — | Telegram Bot API token (secret). |
| `GONDOLIER_TELEGRAM_BASE_URL` | `https://api.telegram.org` | Telegram Bot API base URL. |
| `GONDOLIER_WEBHOOK_<NAME>` | — | Secret webhook URL referenced by `webhookUrlRef` in pipeline JSON. |

### 6.3 Pipeline Notification JSON Fields
Add entries to the `notifications` array in a pipeline definition or application notification config.

| Field | Type | Description |
| --- | --- | --- |
| `type` | string | Channel type: `email`, `telegram`, `teams`, `slack`, or `webhook`. |
| `address` | string | Comma-separated email recipients, Slack channel, or webhook URL. |
| `chatId` | string | Telegram chat ID or comma-separated chat IDs. |
| `webhookUrl` | string | Direct webhook URL for `teams`, `slack`, or `webhook`. |
| `webhookUrlRef` | string | Name of an environment secret holding the webhook URL. |
| `when` | string[] | Events: `pipeline.starting`, `pipeline.complete`, `pipeline.failed`, `stage.starting`, `stage.complete`, `stage.failed`, `manualJudgment`. |
| `message` | object | Map of event key to `{"text": "..."}` template. Supports Go `text/template` fields (`.App`, `.Pipeline`, `.ExecutionID`, `.StageName`, `.Status`, `.URL`, `.ApproveURL`) and `${ ... }` pipeline expressions. |

### 6.4 Notification API Endpoints
1. List delivery history and status:
   ```bash
   curl http://127.0.0.1:7101/notifications
   ```
2. Send a test notification through Dogana:
   ```bash
   curl -X POST http://127.0.0.1:7101/notifications/test \
     -H 'Content-Type: application/json' \
     -d '{"type":"webhook","webhookUrl":"http://example.local/hook","application":"gondolier-demo","pipeline":"release"}'
   ```

---

## 7. Stage Logs and Piazza Execution UI

### 7.1 Stage Logs (Doge)
Doge records up to 500 timestamped log entries (`timestamp`, `level`, `message`, `taskId`) for each stage. Doge persists stage logs with the execution and publishes each new line on the SSE stream (`/stream`) as a `stage.log` event.

1. Fetch logs for a stage through Dogana:
   ```bash
   curl "http://127.0.0.1:7101/pipelines/<execution-id>/stages/<stage-id>/logs?level=INFO"
   ```
2. Fetch pipeline revision history through Dogana:
   ```bash
   curl "http://127.0.0.1:7101/pipelines/<app>/<pipeline-name>/history?limit=20"
   ```

### 7.2 Piazza Visual Tools
1. Open the **Pipelines** view to inspect each execution as an interactive SVG stage graph with parallel branches and status colors.
2. Click any stage node to open the stage details panel and view live-tailed stage logs with level filters and auto-scroll.
3. Click **History** on any pipeline to compare two saved revisions in a unified or side-by-side JSON diff and restore an earlier revision.
4. Click **Configure** and select the **Notifications** tab to edit channel rules and send test notifications.

---

## 8. Observability, Tracing, and Backup

### 8.1 Structured Logging and W3C Trace Propagation
All microservices emit structured logs through Go `log/slog` and propagate W3C `traceparent` and `tracestate` headers across every internal HTTP call.

| Environment Variable | Default | Description |
| --- | --- | --- |
| `GONDOLIER_LOG_FORMAT` | `text` (`json` in Helm) | Log output format: `text` or `json`. |
| `GONDOLIER_LOG_LEVEL` | `info` | Minimum log level: `debug`, `info`, `warn`, or `error`. |
| `GONDOLIER_SHUTDOWN_TIMEOUT_SEC` | `5` | Maximum seconds to drain active HTTP requests during graceful shutdown (`SIGINT`/`SIGTERM`). |

Each incoming request parses `Traceparent` (or starts a new root trace), creates a child span, returns `Traceparent` in the HTTP response, forwards `Traceparent` to downstream services, and attaches `trace_id`, `span_id`, and `parent_span_id` to context-aware log records.

### 8.2 Kubernetes Monitoring (Prometheus Operator and Grafana)
Enable the optional monitoring manifests in `charts/gondolier/values.yaml`:
- `monitoring.serviceMonitor.enabled: true` creates a `ServiceMonitor` scraping `/metrics` across all Gondolier Services.
- `monitoring.prometheusRule.enabled: true` installs alerting rules (`GondolierServiceDown`, `GondolierHighHTTP5xxRate`, `GondolierHighPipelineFailureRate`, `GondolierRegistryPollErrors`).
- `monitoring.grafanaDashboard.enabled: true` creates a `ConfigMap` labeled `grafana_dashboard: "1"` with an overview dashboard (`gondolier-overview.json`).

### 8.3 Backup and Restore (Archivio and PostgreSQL)
Administrators can export and restore all Archivio collections through Dogana (`GET /backup/export` and `POST /backup/restore?mode=merge|replace&dryRun=true|false`) or dump and restore PostgreSQL tables directly with the CLI:

1. Export Archivio metadata to a JSON file:
   ```bash
   ./bin/gondolier cli backup export archivio-backup.json
   ```
2. Validate a restore without mutating state:
   ```bash
   ./bin/gondolier cli backup restore archivio-backup.json --mode=replace --dry-run
   ```
3. Restore Archivio metadata:
   ```bash
   ./bin/gondolier cli backup restore archivio-backup.json --mode=merge
   ```
4. Export and restore PostgreSQL tables (`gondolier_kv` and `gondolier_kv_history`) when `GONDOLIER_POSTGRES_URL` is set:
   ```bash
   ./bin/gondolier cli backup pg-export pg-backup.json
   ./bin/gondolier cli backup pg-restore pg-backup.json --replace
   ```
5. To run scheduled backups in Kubernetes, set `backup.enabled=true` in Helm values to deploy a `CronJob` and backup PVC.

---

## 9. Releases and Distribution
Tagging a semantic version (`v*`) triggers `.github/workflows/release.yml`:
1. **Binaries & SBOMs:** GoReleaser (`.goreleaser.yaml`) builds `gondolier` and `gdl` for `linux`, `darwin`, and `windows` (`amd64`, `arm64`), generates SPDX SBOMs, and signs `checksums.txt` via keyless Cosign OIDC.
2. **Multi-Arch Container Image:** Builds and pushes `linux/amd64` and `linux/arm64` images to `ghcr.io/<owner>/gondolier` with SBOM/provenance attestations and Cosign signature.
3. **Helm Chart (OCI):** Packages and publishes `charts/gondolier` to `oci://ghcr.io/<owner>/charts/gondolier`.

Create a release:
```bash
git tag v1.0.0
git push origin v1.0.0
```
