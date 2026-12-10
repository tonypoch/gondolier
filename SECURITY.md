# Security Policy

## Supported Versions

| Version | Supported |
| --- | --- |
| `1.2.x` | Yes |
| `1.1.x` | Security fixes only |
| `< 1.1` | No |

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for suspected security vulnerabilities.

Report vulnerabilities privately using GitHub Security Advisories:
- https://github.com/tonypoch/gondolier/security/advisories/new

Please include:
- Affected component(s) and version (`gondolier version` / container tag)
- Clear reproduction steps or proof-of-concept
- Potential impact and any suggested remediation

We aim to acknowledge reports within **48 hours** and provide an initial triage and remediation timeline within **5 business days**.

## Supply-Chain & Security Controls

- **Zero external Go runtime dependencies** (Go standard library only).
- **Container & binary signing:** All release images (`ghcr.io/tonypoch/gondolier`) and binary checksums are signed keyless with Sigstore Cosign OIDC and accompanied by SPDX SBOMs and SLSA provenance.
- **Automated CI security gates:** Trivy container & IaC scanning (`HIGH,CRITICAL`), CodeQL (Go + JS), `gosec`, `govulncheck`, Gitleaks, `zizmor`, and OpenSSF Scorecard with all GitHub Actions pinned to 40-char commit SHAs.
- **Runtime hardening:** Strict CSP (`script-src 'self'`), CSRF double-submit cookies, SSRF egress guard (`netguard`), AES-256-GCM at-rest encryption, HA-safe SHA-256 audit hash chain, internal HMAC auth, and `cert-manager` mTLS.
