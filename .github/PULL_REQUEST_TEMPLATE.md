## Summary
<!-- Describe what this PR changes and why. -->

## Type of Change
- [ ] Bug fix
- [ ] New feature
- [ ] Documentation / DX
- [ ] Observability / Helm / CI

## Verification Checklist
- [ ] `go.mod` has **zero** external Go dependencies
- [ ] `gofmt -l .` returns no unformatted files
- [ ] `go vet ./...` passes
- [ ] `go test -race -count=1 ./...` passes
- [ ] `helm lint charts/gondolier` passes (if chart files changed)
- [ ] Documentation / `gdl --help` updated if user-facing behavior changed
