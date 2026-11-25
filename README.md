# Gondolier Continuous Delivery Platform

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

## 3. Git Triggers, Pipeline-as-Code, Templates, and Expected Artifacts

### 3.1 Git Webhook Triggers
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

### 3.2 Pipeline-as-Code
Archivio syncs JSON pipeline files from Git repositories (default path `.gondolier/pipelines/`). Synced pipelines set `managedBy: "git"` and `sourceCommit`. Archivio rejects manual edits to Git-managed pipelines with HTTP `409` unless you pass `?force=true`. Removed repository files disable the corresponding pipelines.

| Endpoint | Method | Purpose |
| --- | --- | --- |
| `/pipelineRepos` | `GET`, `POST` | List or register pipeline repositories (`application`, `provider`, `slug`, `branch`, `path`, `tokenRef`). |
| `/pipelineRepos/{id}` | `GET`, `DELETE` | Inspect or delete a pipeline repository. |
| `/pipelineRepos/{id}/sync` | `POST` | Fetch pipeline files from the provider API and upsert them into Archivio. |

1. Export the Git API token environment variable referenced by `tokenRef`.
2. Register the repository with `POST /pipelineRepos`.
3. Trigger a manual sync with `./bin/gondolier cli repo sync <repo-id>`, or push to the configured branch to sync automatically.

### 3.3 Pipeline Templates
Archivio stores versioned pipeline templates with typed variables (`string`, `int`, `bool`, `list`, `object`), stages, triggers, notifications, and expected artifacts. A pipeline sets `type: "templatedPipeline"`, `template: { "id": "...", "version": "..." }`, `variables`, and optional `stageOverrides` (`replace`, `injectBefore`, `injectAfter`, `remove` by `refId`). Doge renders templates at execution start so template updates take effect automatically. Reference template variables in stages as `${ templateVariables.name }`.

| Endpoint | Method | Purpose |
| --- | --- | --- |
| `/pipelineTemplates` | `GET`, `POST` | List or save versioned pipeline templates. |
| `/pipelineTemplates/{id}` | `GET` | Fetch the latest version of a template. |
| `/pipelineTemplates/{id}/{version}` | `GET`, `DELETE` | Fetch or delete a specific template version. |
| `/pipelineTemplates/plan` | `POST` | Render a templated pipeline preview and return validation errors. |

1. Save a template with `./bin/gondolier cli template save template.json`.
2. Preview and validate a templated pipeline with `./bin/gondolier cli template plan pipeline.json`.

### 3.4 Expected Artifacts
Define `expectedArtifacts` on a pipeline (`id`, `displayName`, `matchArtifact`, `useDefaultArtifact`, `defaultArtifact`, `usePriorArtifact`, `required`). At execution start, Doge binds each expected artifact in order: trigger artifacts, prior execution artifact, default artifact. If a required artifact remains unresolved, Doge marks the execution `TERMINAL` with an error message.

Reference bound artifacts in pipeline expressions with `${ #artifact('docker-image').reference }` or `${ trigger.artifacts[0].reference }`. In `deployManifest` and `bakeManifest` stages, set `expectedArtifactId` to substitute container images or pass input artifacts automatically.
