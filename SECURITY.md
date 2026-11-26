# Security Policy

## Supported Versions

| Version | Supported |
| ------- | --------- |
| 1.x     | Yes       |

## Reporting a Vulnerability

Please report security vulnerabilities privately via [GitHub Security Advisories](https://github.com/tonypoch/gondolier/security/advisories/new).

Do not open public issues for undisclosed security vulnerabilities. Include:
- A clear description of the vulnerability and affected component.
- Steps to reproduce or a proof of concept.
- Potential impact and any suggested remediation.

You will receive an acknowledgment within 72 hours.

## Built-in Security Controls

- Zero external Go runtime dependencies (Go standard library only).
- Container images scanned with Trivy (`HIGH`/`CRITICAL` gate) and signed with Cosign + SPDX SBOM.
- Per-route RBAC (`consiglio`), internal HMAC-SHA256 service authentication, optional TLS/mTLS, AES-256-GCM at-rest encryption, SSRF egress guard (`fondamenta/netguard`), and tamper-evident SHA-256 hash-chain audit logging.
