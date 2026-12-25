# Supported Deployment Matrix & Supply-Chain Policy

This document records the runtime, framework, database, and Redis versions Khrona targets and tests against, along with dependency-update ownership and artifact signing/provenance expectations.

## Supported Runtime & Framework Matrix

| Component | Baseline / Tested Version | Notes |
| --- | --- | --- |
| JDK | `21` (Eclipse Temurin, bytecode target `JVM_21`) | Required runtime and build target. |
| Kotlin | `2.4.10` | Kotlin-first `suspend` API; see [API and compatibility policy](api-and-compatibility.md). |
| `kotlinx.coroutines` | `1.11.0` | Exposed as `api` dependency of `khrona-core`. |
| `kotlinx.serialization-json` | `1.13.0` | Exposed as `api` dependency of `khrona-core`. |
| Ktor (`khrona-ktor`) | `3.6.3` | `ktor-server-core-jvm` exposed as `api`. |
| Micrometer (`khrona-observability`) | `1.18.1` | Optional host-provided adapter dependency. |
| OpenTelemetry (`khrona-observability`) | `1.69.1` | Optional host-provided adapter dependency. |

## Supported Storage Backends

| Backend | Driver / Client (tested) | Scope & Limitations |
| --- | --- | --- |
| `MemoryJobStore` | Built-in (`khrona-store-memory`) | Single-process, dev, and test workloads. Normalizes payloads via `PayloadCodec`. |
| PostgreSQL (`PostgresDialect`) | `org.postgresql:postgresql:42.7.15` | Production multi-node store; covered by Testcontainers and Dockerized Ktor E2E. |
| MySQL (`MySqlDialect`) | `com.mysql:mysql-connector-j:9.2.0` | Production multi-node store; covered by Testcontainers. |
| Oracle (`OracleDialect`) | `com.oracle.database.jdbc:ojdbc11:23.26.4.0.0` | Production multi-node store; covered by Testcontainers. |
| H2 (`H2Dialect`) | `com.h2database:h2:2.6.260` | Embedded testing / local development. |
| Redis (`RedisJobStore`) | `io.lettuce:lettuce-core:7.9.0.RELEASE` | **Standalone Redis or single-slot proxy only.** Hash tags ensure same-slot Lua execution, but full cluster-aware routing/failover is not part of the current supported matrix. |

`HikariCP` is **not** a runtime dependency of `khrona-store-jdbc`; host applications supply any `javax.sql.DataSource`.

## Dependency Updates & Vulnerability Scanning

- **Automated updates:** [`.github/dependabot.yml`](../.github/dependabot.yml) opens weekly PRs for Gradle dependencies and GitHub Actions workflows.
- **Ownership:** Repository maintainers review and triage Dependabot PRs and GitHub Security Advisories (see [`SECURITY.md`](../SECURITY.md)).
- **Vulnerability reporting:** Private disclosures go through GitHub Security Advisories rather than public issues.

## Artifact Signing, Provenance & SBOM Expectations

- **Signing:** All Maven Central artifacts are GPG-signed during `./gradlew publishAggregationToCentralPortal` (using `GPG_PRIVATE_KEY` and `GPG_PASSPHRASE` repository secrets) and published with checksums verified by Maven Central.
- **Release gating:** [`.github/workflows/publish.yml`](../.github/workflows/publish.yml) gates publication on three parallel verification jobs (`verify-test`, `verify-e2e`, and `verify-mutation` covering `check-release-version.sh`, `checkKotlinAbi`, `test`, `:khrona-ktor:compatibilityTest`, JaCoCo thresholds + `check_coverage.py`, `:khrona-ktor:e2eTest`, and Pitest mutation testing + `check_mutation_coverage.py`) running on the exact tagged commit.
- **GitHub releases:** Managed by JReleaser (`jreleaser.yml`) for release notes and tag visibility only; JAR assets are distributed solely via Maven Central.
- **SBOM / provenance:** Automated CycloneDX SBOM generation and SLSA provenance attestations are not yet generated in CI and remain a follow-up item for post-1.0 hardening unless required earlier.
