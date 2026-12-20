# API-1: Stable API and SPI Specification

## Scope

Finalizes Khrona's `1.0` public Kotlin API, SPI contracts, cross-store payload model, automated binary/source compatibility gates, and deprecation policy (`API-1` in `docs/1.0-readiness.md`):

1. **Public Kotlin API & Encapsulation Boundaries:**
   - Supported public packages:
     - `io.khrona.core` (`Scheduler`, `Khrona` / `KhronaConfig` / `JobBuilder` / `RetryPolicyBuilder` / `RetentionPolicy`, `JobDefinition`, `JobHandler`, `Trigger` / `CronTrigger` / `IntervalTrigger` / `OneTimeTrigger`, `RetryPolicy`, `ConcurrencyPolicy`, `MisfirePolicy`, `JobExecution`, `ExecutionStatus`, `ExecutionContext`, `ShutdownCheckpointException`, `PayloadCodec`, management/DLQ/reconciliation DTOs, `SchedulerHealth` / `StoreHealth` / `HealthStatus`, `KhronaObserver` / `CompositeKhronaObserver` / `ObservableJobStore` / `observedBy` / `ErrorDiagnosticFormatter`, `JobStore`, and built-in `DurationSerializer` / `InstantSerializer` / `UUIDSerializer`).
     - `io.khrona.core.testing` (`JobStoreContract` in `khrona-core` `testFixtures`).
     - `io.khrona.ktor` (`KhronaPlugin`, `Khrona`, `Application.installKhrona`, `Application.scheduler`).
     - `io.khrona.observability` (`MicrometerKhronaObserver`, `OpenTelemetryKhronaObserver`).
     - `io.khrona.store.memory` (`MemoryJobStore`).
     - `io.khrona.store.jdbc` (`JdbcJobStore`, `JdbcDialect`, `PostgresDialect`, `MySqlDialect`, `OracleDialect`, `H2Dialect`).
     - `io.khrona.store.redis` (`RedisJobStore`, `RedisJobStoreConfig`, `KhronaRedisOomException`).
   - Encapsulate internal-only `HandlerRegistry` (`internal class HandlerRegistry`) and tighten Gradle `api` vs `implementation` boundaries (`cron-utils` hidden as `implementation` in `khrona-core`; `HikariCP` moved to `testImplementation` in `khrona-store-jdbc`; `ktor-server-core` and `lettuce-core` declared as `api` where exposed in public signatures).
   - **Java entry points:** Khrona 1.0 is explicitly Kotlin-first (`suspend` APIs and coroutine-scoped handlers). No separate blocking/CompletableFuture Java wrapper facade is shipped in 1.0; standard JDK boundary types (`java.time.*`, `java.util.UUID`, `javax.sql.DataSource`, `AutoCloseable`) are used at configuration and infrastructure boundaries.

2. **Stabilized `JobStore` & `JdbcDialect` SPI Contracts:**
   - Explicit ownership fencing (`<workerId>:<claimId>` opaque claim tokens), strict unexpired-lease heartbeat rules, tombstone/pause enforcement, `PENDING` non-overwrite invariant on `saveExecution`, atomicity requirements vs sequential interface default fallbacks, and exception/cancellation/health contracts documented on `JobStore` and in `docs/api-and-compatibility.md`.

3. **Portable Payload Serialization & Schema Evolution (`PayloadCodec`):**
   - Shared `PayloadCodec` in `io.khrona.core` defining the canonical JSON-compatible payload model (`null`, `Boolean`, `String`, `Long`, `Double`, immutable `List<Any?>`, immutable `Map<String, Any?>`) plus `@Serializable` conversion helpers (`PayloadCodec.toPayload`, `PayloadCodec.fromPayload`, and `ExecutionContext.decodePayload`) using `ignoreUnknownKeys = true` and `encodeDefaults = true` by default for forward/backward rolling-upgrade compatibility.
   - Enforced identically across `MemoryJobStore`, `JdbcJobStore`, `RedisJobStore`, and `MockJobStore`, verified by `JobStoreContract`.

4. **Automated Binary & Source Compatibility Checks + Deprecation Policy:**
   - Kotlin Gradle `abiValidation` enabled across all 6 published modules with checked-in `api/<module>.api` binary signature dumps verified during `./gradlew check` and CI.
   - Dedicated external-consumer `compatibilityTest` suite in `khrona-ktor` (compiled without internal friend-path visibility) keeping both a legacy v0.6/v0.7 consumer + minimal-SPI fixture and a finalized 1.0 public API consumer fixture.
   - Dockerized Ktor E2E generator (`:khrona-ktor:e2eTest`) updated to round-trip manual trigger payloads via `PayloadCodec.toPayload` and `ExecutionContext.decodePayload`.
   - Published SemVer 2.0 compatibility guarantees, payload evolution playbook, and `@Deprecated` lifecycle policy in `docs/api-and-compatibility.md`.
