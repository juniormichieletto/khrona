# Security Policy

## Supported Versions

Security fixes are released on the latest supported minor line. Once `1.0.0` is published, critical fixes will target the latest `1.x` release.

| Version | Supported |
| --- | --- |
| `1.0.0-rc.x` (release candidate) | Yes (latest RC) |
| `0.7.x` (pre-1.0) | Yes (latest patch) |
| `< 0.7.0` | No — upgrade to the latest release |

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for security vulnerabilities.

Instead, report vulnerabilities privately using **GitHub Security Advisories** ("Report a vulnerability" in the repository's **Security** tab):

https://github.com/juniormichieletto/khrona/security/advisories/new

Please include as much of the following as you can:

- Affected Khrona module(s) and version
- Store backend (`Memory`, `JDBC` engine/version, or `Redis` version)
- Reproduction steps or a minimal proof of concept
- Potential impact and any suggested mitigation

## Response Expectations

- **Initial acknowledgment:** within 5 business days
- **Triage & severity assessment:** within 10 business days
- **Fix & advisory:** coordinated privately before public disclosure, shipped as a patch release when confirmed

## Operational Security Guidance

- Khrona stores job payloads and failure diagnostics as configured by the host application. Avoid placing secrets, tokens, or unredacted PII in execution payloads, and configure `ErrorDiagnosticFormatter` to redact or bound sensitive exception messages.
- Khrona does not expose HTTP endpoints or authentication itself; host applications own HTTP routes, access control, TLS, and network isolation for databases and Redis.
