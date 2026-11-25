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

## 3. Notifications (Campanile)

### 3.1 Supported Channels
Campanile sends pipeline and stage lifecycle notifications through five channel types: `email`, `telegram`, `teams`, `slack`, and `webhook`. Campanile retries temporary delivery errors with exponential backoff and stores the status and error message in the notification history.

### 3.2 Environment Variables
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

### 3.3 Pipeline Notification JSON Fields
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

### 3.4 Notification API Endpoints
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

## 4. Stage Logs and Piazza Execution UI

### 4.1 Stage Logs (Doge)
Doge records up to 500 timestamped log entries (`timestamp`, `level`, `message`, `taskId`) for each stage. Doge persists stage logs with the execution and publishes each new line on the SSE stream (`/stream`) as a `stage.log` event.

1. Fetch logs for a stage through Dogana:
   ```bash
   curl "http://127.0.0.1:7101/pipelines/<execution-id>/stages/<stage-id>/logs?level=INFO"
   ```
2. Fetch pipeline revision history through Dogana:
   ```bash
   curl "http://127.0.0.1:7101/pipelines/<app>/<pipeline-name>/history?limit=20"
   ```

### 4.2 Piazza Visual Tools
1. Open the **Pipelines** view to inspect each execution as an interactive SVG stage graph with parallel branches and status colors.
2. Click any stage node to open the stage details panel and view live-tailed stage logs with level filters and auto-scroll.
3. Click **History** on any pipeline to compare two saved revisions in a unified or side-by-side JSON diff and restore an earlier revision.
4. Click **Configure** and select the **Notifications** tab to edit channel rules and send test notifications.
