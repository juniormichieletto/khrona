# Khrona API, SPI, and Compatibility Policy

This document defines what Khrona supports as public API from 1.0 onward, the contracts custom store authors must satisfy, how payloads evolve across versions, and how compatibility is enforced.

## Supported public API

| Module | Package | Supported surface |
| --- | --- | --- |
| `khrona-core` | `io.khrona.core` | `Scheduler`, `Khrona { }` / `KhronaConfig` / `JobBuilder` / `RetryPolicyBuilder` / `RetentionPolicy`, `JobDefinition`, `JobHandler`, `Trigger` (`CronTrigger`, `IntervalTrigger`, `OneTimeTrigger`), `RetryPolicy`, `ConcurrencyPolicy`, `MisfirePolicy`, `JobExecution`, `ExecutionStatus`, `ExecutionContext`, `ShutdownCheckpointException`, `PayloadCodec`, `DurationSerializer` / `InstantSerializer` / `UUIDSerializer`, management / DLQ / reconciliation DTOs, health types, `KhronaObserver` and related observability types, and the `JobStore` SPI. |
| `khrona-core` (test fixtures) | `io.khrona.core.testing` | `JobStoreContract` for custom store verification. |
| `khrona-ktor` | `io.khrona.ktor` | `KhronaPlugin`, `Khrona`, `Application.installKhrona`, `Application.scheduler`. |
| `khrona-observability` | `io.khrona.observability` | `MicrometerKhronaObserver`, `OpenTelemetryKhronaObserver`. |
| `khrona-store-memory` | `io.khrona.store.memory` | `MemoryJobStore`. |
| `khrona-store-jdbc` | `io.khrona.store.jdbc` | `JdbcJobStore`, `JdbcDialect`, `PostgresDialect`, `MySqlDialect`, `OracleDialect`, `H2Dialect`. |
| `khrona-store-redis` | `io.khrona.store.redis` | `RedisJobStore`, `RedisJobStoreConfig`, `KhronaRedisOomException`. |

Anything declared `internal` or `private`, and any class not listed above, is an implementation detail and may change in any release.

**Java:** Khrona 1.0 is Kotlin-first. Public APIs are `suspend` functions and coroutine-scoped handlers; no blocking or `CompletableFuture` facade ships in 1.0. JDK types (`java.time.*`, `java.util.UUID`, `javax.sql.DataSource`) are used at configuration boundaries.

**Transitive dependencies:** `kotlinx-coroutines`, `kotlinx-serialization-json`, `ktor-server-core` (for `khrona-ktor`), and `lettuce-core` (for `khrona-store-redis`) are exposed as `api` because they appear in public signatures. `cron-utils` and `slf4j-api` are internal implementation dependencies. `HikariCP` is no longer a runtime dependency of `khrona-store-jdbc`; supply any `DataSource` you prefer.

## `JobStore` SPI contract

Custom stores must satisfy `io.khrona.core.testing.JobStoreContract`. Key rules:

- **Ownership fencing.** Each claim is owned by an opaque `workerId` token for a lease window. `claimExecution` claims only `PENDING` or lease-expired executions, and refuses jobs persisted as `paused` or `tombstoned`.
- **Heartbeat.** Extends a lease only for the current owner while the lease is strictly unexpired. Expired leases are never revived.
- **Status transitions.** When `workerId` is non-null, `updateExecutionStatus` / `completeExecution` must verify active ownership atomically. Releasing to `PENDING` clears `workerId`, `startedAt`, and `expiresAt`. Terminal transitions record `completedAt`.
- **No `PENDING` overwrite.** `saveExecution` with `PENDING` must not overwrite an existing non-`PENDING` execution.
- **Atomic overrides.** Interface defaults for `registerJobDefinition`, `seedInitialExecution`, `completeExecution`, `replayDeadLetterExecution`, `cancelPendingExecutions`, `countExecutions`, and filtered `listEligibleExecutions` are sequential fallbacks for minimal stores. Distributed stores must override them atomically.
- **Payloads.** Must follow `PayloadCodec` (below) and reject unsupported values with `IllegalArgumentException`.
- **Cancellation.** Rethrow `CancellationException` unchanged.

`JdbcDialect` implementations must keep the documented positional parameter order (see `JdbcDialect.heartbeatSql()`).

## Payload serialization and evolution

All built-in stores share `PayloadCodec`, so a payload round-trips to the same runtime value whether it was stored in memory, a database, or Redis.

| Input | Stored / returned as |
| --- | --- |
| `null`, `Boolean`, `String` | unchanged |
| `Byte`, `Short`, `Int`, `Long` | `Long` |
| `Float`, `Double` (finite) | `Double` |
| `Iterable` (including `Set`) | unmodifiable `List<Any?>` |
| `Map<String, *>` | unmodifiable `Map<String, Any?>` |

`NaN` / `Infinity`, `BigDecimal` / `BigInteger`, integers outside signed 64-bit `Long` range (such as `ULong > Long.MAX_VALUE`), cyclic references, nesting deeper than 64 levels, non-`String` map keys, and arbitrary objects fail fast with `IllegalArgumentException` on write (encode arbitrary-precision or unsigned 64-bit values as `String`). When reading legacy persisted JSON via `decodeFromJsonString`, out-of-range integers or overflow numbers are preserved as their raw `String` content instead of silently rounding to `Double`. `MemoryJobStore` now applies the same normalization, so in-memory tests behave like production stores (an `Int` payload comes back as `Long`, for example).

**Typed payloads.** Use `@Serializable` classes:

```kotlin
@Serializable
data class InvoicePayload(val invoiceId: String, val amountCents: Long, val currency: String = "USD")

scheduler.startJob("bill", payload = PayloadCodec.toPayload(InvoicePayload("inv-1", 5000)))

job("bill") {
    execute {
        val invoice = decodePayload<InvoicePayload>()
    }
}
```

**Evolution rules for rolling upgrades.** `PayloadCodec.DEFAULT_JSON` uses `ignoreUnknownKeys = true` and `encodeDefaults = true`:

- Add fields only with default values, so old payloads decode on new nodes.
- Old nodes ignore fields added by new nodes.
- Do not rename or change the type of an existing field. Add a new field, migrate readers, then stop writing the old one in a later release.
- For breaking shape changes, include a `schemaVersion` field and branch on it, or register a new job ID.

## Compatibility enforcement

- **Binary compatibility.** Kotlin ABI validation is enabled for all published modules. Reference dumps live in `<module>/api/<module>.api` and are checked by `./gradlew checkKotlinAbi` (part of `check`). After an intentional API change, run `./gradlew updateKotlinAbi` and commit the updated dumps for review.
- **Source compatibility.** `:khrona-ktor:compatibilityTest` compiles and runs external-consumer fixtures in a separate source set without `internal` access:
  - `LegacyConsumerCompatibilityTest`: pre-1.0 (0.6/0.7) consumer DSL, standalone `Scheduler`, Ktor plugin, and minimal custom `JobStore` / `JdbcDialect` implementations.
  - `PublicApiSurfaceCompatibilityTest`: the 1.0 handler/`ExecutionContext`/`PayloadCodec`, observability, and operator APIs across stores.
- **Generated consumer.** `:khrona-ktor:e2eTest` builds a fresh Ktor app against locally published artifacts.

## Versioning and deprecation policy

Khrona follows [Semantic Versioning 2.0](https://semver.org/) from 1.0.0:

- **Patch (1.0.x):** bug fixes only; no public API or ABI changes.
- **Minor (1.x.0):** backward-compatible additions. New `JobStore` methods must ship with a default implementation, and public `data class` models must preserve existing constructor/`copy` binary signatures (verified by `checkKotlinAbi`).
- **Major (x.0.0):** may remove deprecated APIs or make breaking SPI changes, with an upgrade guide.

Deprecation lifecycle:

1. Mark with `@Deprecated(level = WARNING)` and a `ReplaceWith` where possible, documented in `CHANGELOG.md`.
2. Keep it for at least one minor release, then optionally raise to `ERROR`.
3. Remove only in the next major release.

Persisted data formats (JDBC schema, Redis keys, stored JSON) follow the same policy; migration requirements are covered by `UPG-1`.
