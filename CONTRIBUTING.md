# Contributing to Gondolier

Thank you for your interest in contributing to **Gondolier**!

## Core Engineering Principles

1. **Zero external Go dependencies (`stdlib` only):** `go.mod` must remain free of third-party Go modules. All HTTP, TLS, SQL wire protocol, JWT/OIDC, crypto, and YAML/JSON logic uses the Go standard library.
2. **Security by default:** Keep `runAsNonRoot: true`, `readOnlyRootFilesystem: true`, `seccompProfile: RuntimeDefault`, SSRF egress allowlists, and fail-closed RBAC intact.
3. **Every change is tested:** Add or update unit/integration tests and run them with `-race`.

## Local Development Setup

- Go `1.24+` (CI runs on latest stable Go)
- Docker & Docker Compose (for distributed E2E tests)
- Helm `3.x` (for chart linting)
- Optional: `k3d` + `kubectl` for live Kubernetes testing

### Quick Verification Commands

```bash
# Format & static analysis
gofmt -w .
go vet ./...

# Unit & integration tests with race detector
go test -race -count=1 ./...

# Build binaries
go build -o bin/gondolier ./cmd/gondolier
go build -o bin/gdl ./cmd/gdl

# Helm chart lint
helm lint charts/gondolier
```

## Submitting a Pull Request

1. Fork the repository and create a feature branch from `main`.
2. Keep commits focused with clear, descriptive messages (e.g. `feat(gdl): add init and doctor commands`).
3. Ensure `gofmt`, `go vet`, `go test -race ./...`, and `helm lint charts/gondolier` all pass locally.
4. Fill out the PR template and link any related issue.

## Reporting Security Issues

Please do **not** open a public issue for security vulnerabilities. Follow [SECURITY.md](SECURITY.md) instead.
