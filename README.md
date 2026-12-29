# Khrona

[![Maven Central](https://img.shields.io/maven-central/v/io.github.juniormichieletto/khrona-ktor?label=maven%20central)](https://central.sonatype.com/artifact/io.github.juniormichieletto/khrona-ktor)
[![CI](https://github.com/juniormichieletto/khrona/actions/workflows/ci.yml/badge.svg)](https://github.com/juniormichieletto/khrona/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Website](https://img.shields.io/badge/docs-github%20pages-2ea44f)](https://juniormichieletto.github.io/khrona/)

**Khrona** is a coroutine-native job scheduling and background execution runtime designed for Kotlin and deeply integrated with Ktor — reliable cron, retries, and fenced distributed locking on PostgreSQL, MySQL, Oracle, or Redis, without pulling in Quartz, Spring, or fragile `while (true) { delay(...) }` loops.

```kotlin
fun Application.module() {
    install(Khrona) {
        store = MemoryJobStore() // Swap for JdbcJobStore or RedisJobStore in production
    }

    launch {
        scheduler {
            job("cleanup") {
                every(5.minutes)
                execute { println("Running scheduled task") }
            }
        }
    }
}
```

> **Etymology:** The name **Khrona** is inspired by **Chronos** (Ancient Greek: χρόνος, “time”), the personification of time and the root of modern terms like “chronology.” The stylized spelling reflects a modern, system-oriented interpretation of temporal control and scheduling.

## Table of Contents

- [Why Khrona?](#why-khrona)
- [Features](#features)
- [Installation](#installation)
- [Install with an AI Agent](#install-with-an-ai-agent)
- [Upgrading to 1.0.0](#upgrading-to-100)
- [Upgrading to 0.6.0](#upgrading-to-060)
- [Quick Start (In-Memory)](#quick-start-in-memory)
- [Persistent Storage (JDBC)](#persistent-storage-jdbc)
  - [Flyway-managed schema](#flyway-managed-schema)
- [Persistent Storage (Redis)](#persistent-storage-redis)
  - [Local Redis for Development](#local-redis-for-development)
- [MySQL 8 & Multi-Node Testing](#mysql-8--multi-node-testing)
  - [Local Multi-Instance Setup](#local-multi-instance-setup)
- [End-to-End Dockerized Ktor Tests](#end-to-end-dockerized-ktor-tests)
- [Performance Benchmark Suite](#performance-benchmark-suite)
- [Advanced Configuration](#advanced-configuration)
  - [Retry Policies](#retry-policies)
  - [Concurrency & Locking](#concurrency--locking)
  - [Long-Running Jobs, Timeouts, and Restarts](#long-running-jobs-timeouts-and-restarts)
  - [Graceful Shutdown and Cancellation](#graceful-shutdown-and-cancellation)
  - [Structured Payloads](#structured-payloads)
  - [Misfire Policies](#misfire-policies)
  - [Correlation ID & Observability](#correlation-id--observability)
    - [Zero-Dependency Observer SPI (KhronaObserver)](#zero-dependency-observer-spi-khronaobserver)
    - [Micrometer and OpenTelemetry (khrona-observability)](#micrometer-and-opentelemetry-khrona-observability)
    - [Health, Readiness, and Outage Recovery](#health-readiness-and-outage-recovery)
    - [Error Diagnostics and Sensitive Data](#error-diagnostics-and-sensitive-data)
- [Manual Control (Standalone)](#manual-control-standalone)
  - [Job Management API](#job-management-api)
- [Trigger Formats](#trigger-formats)
  - [Cron Trigger (Unix Format)](#cron-trigger-unix-format)
  - [Interval Trigger](#interval-trigger)
- [Architecture at a Glance](#architecture-at-a-glance)
- [Job Execution Flow](#job-execution-flow)
- [Roadmap](#roadmap)
- [License](#license)

## Why Khrona?

If you run Kotlin and Ktor without Spring, scheduling background work usually means choosing between a fragile coroutine loop or a heavy Java framework. Khrona sits in the middle:

| Capability | Khrona | Quartz | JobRunr | `while (true) { delay(...) }` |
| --- | --- | --- | --- | --- |
| **Coroutine-native** | Yes (`suspend` handlers, structured cancellation) | Thread-based | Thread/lambda-based | Yes |
| **Framework footprint** | Lightweight Kotlin + Ktor plugin | Heavy Java legacy API | Medium (often Spring-oriented) | Zero |
| **Persistent & distributed** | JDBC (Postgres, MySQL, Oracle, H2) & Redis | JDBC (`JobStoreTX`) | SQL / NoSQL | No (lost on restart / duplicates per pod) |
| **Fenced lease safety** | Built-in (`claimed_by`, expiry, heartbeat) | Lock-based clustering | Built-in | No |
| **Retries, misfires & DLQ** | Built-in | Partial / manual | Built-in | Manual |
| **Observability** | Zero-dep SPI + Micrometer & OTel adapters | Manual | Dashboard / metrics | Manual |

**When *not* to use Khrona:** if you already live inside Spring Boot with `@Scheduled`, need a full workflow/DAG orchestrator (use Temporal), or want a pre-built web dashboard out of the box (use JobRunr).

## Features

- **🚀 Coroutine-native:** Built on Kotlin coroutines for efficient, non-blocking execution.
- **🛠️ Fluent DSL:** Define jobs and schedules using a clean, Kotlin-first DSL.
- **⏱️ Flexible Triggers:**
  - **Interval:** Run jobs at fixed durations (e.g., every 5 minutes).
  - **Cron:** Standard Unix-format cron expressions (`* * * * *`) with optional per-job timezones.
- **🛡️ Reliability & Resilience:**
  - **Retry Policies:** Configurable exponential backoff with jitter.
  - **Concurrency Control:** Manage overlapping executions with `FORBID` or `REPLACE` policies.
  - **Misfire Policies:** Handle delayed executions (FIRE_NOW or IGNORE).
- **💾 Persistence Support:** Durable job storage using JDBC (PostgreSQL, MySQL, Oracle, H2).
- **⚡ Redis Store:** Production-ready Redis coordination with atomic Lua claiming, fenced leases, stale recovery, lock replacement, and retention cleanup.
- **🌐 Distributed Ready:** Multi-node deployment support with deterministic IDs and distributed locking.
- **🔌 Ktor Integration:** First-class Ktor plugin with seamless lifecycle management.

## Installation

Ensure `mavenCentral()` is present in your repositories (projects generated by [start.ktor.io](https://start.ktor.io) usually configure this under `dependencyResolutionManagement` in `settings.gradle.kts`, so you do not need to duplicate it in `build.gradle.kts`):

```kotlin
// build.gradle.kts
repositories {
    mavenCentral()
}

dependencies {
    // For Ktor integration:
    implementation("io.github.juniormichieletto:khrona-ktor:1.0.0-rc.1")
    
    // OR for Standalone Kotlin apps (without Ktor):
    // implementation("io.github.juniormichieletto:khrona-core:1.0.0-rc.1")

    // Choose your storage backend:
    implementation("io.github.juniormichieletto:khrona-store-memory:1.0.0-rc.1") // Dev / testing
    implementation("io.github.juniormichieletto:khrona-store-jdbc:1.0.0-rc.1")   // Production JDBC
    // implementation("io.github.juniormichieletto:khrona-store-redis:1.0.0-rc.1") // Production Redis store

    // Optional Micrometer & OpenTelemetry adapters (bring your own telemetry dependencies):
    // implementation("io.github.juniormichieletto:khrona-observability:1.0.0-rc.1")

    // When using JDBC, add the driver for your database:
    runtimeOnly("org.postgresql:postgresql:42.7.15")          // PostgreSQL
    // runtimeOnly("com.mysql:mysql-connector-j:9.2.0")       // MySQL
    // runtimeOnly("com.oracle.database.jdbc:ojdbc11:23.26.4.0.0") // Oracle
    // runtimeOnly("com.h2database:h2:2.6.260")               // H2
}
```

## Install with an AI Agent

Paste the prompt below into your coding agent (for example, Antigravity, Codex, or Claude Code) inside your Ktor project to install and verify Khrona automatically:

```text
Install Khrona 1.0.0-rc.1 in this Ktor project:

1. Ensure mavenCentral() is configured (check settings.gradle.kts under dependencyResolutionManagement or build.gradle.kts).
2. Add these dependencies to the app module's build.gradle.kts (or gradle/libs.versions.toml if the project uses a version catalog):
   - implementation("io.github.juniormichieletto:khrona-ktor:1.0.0-rc.1")
   - implementation("io.github.juniormichieletto:khrona-store-memory:1.0.0-rc.1")
   (If I asked for JDBC or Redis instead, use khrona-store-jdbc + my DB driver or khrona-store-redis and follow the corresponding section in Khrona's README.)
3. In the Ktor application module (e.g., Application.module(), Application.rootModule() in CODE projects generated by start.ktor.io, or whatever function is listed under ktor.application.modules in application.yaml / application.conf such as configureRouting()):
   - Add these imports (note that Kotlin packages use io.khrona.*, not the Maven groupId):
     import io.khrona.ktor.Khrona
     import io.khrona.ktor.scheduler
     import io.khrona.store.memory.MemoryJobStore
     import io.ktor.server.application.install
     import kotlinx.coroutines.launch
     import kotlin.time.Duration.Companion.minutes
   - Install the plugin:
     install(Khrona) {
         store = MemoryJobStore()
     }
   - Register a simple recurring smoke-test job:
     launch {
         scheduler {
             job("heartbeat") {
                 every(1.minutes)
                 execute {
                     println("Khrona is alive!")
                 }
             }
         }
     }
4. Run ./gradlew build to verify compilation and existing tests pass.
5. Start the application briefly (or temporarily use every(2.seconds) for verification and restore every(1.minutes) afterwards) and confirm the logs show "Starting Khrona Scheduler" and the heartbeat job finishing successfully.
```

## Upgrading to 1.0.0

When upgrading from `0.7.0` to `1.0.0`, review these breaking changes (see [CHANGELOG.md](CHANGELOG.md) for full details):

- **`MemoryJobStore` payload normalization:** `MemoryJobStore` now validates and normalizes payloads via `PayloadCodec` identically to `JdbcJobStore` and `RedisJobStore`:
  - `Byte`/`Short`/`Int` normalize to `Long`; `Float` normalizes to `Double`.
  - `Iterable` (including `Set`) becomes an unmodifiable `List<Any?>`; `Map<String, *>` becomes an unmodifiable `Map<String, Any?>`.
  - Non-finite numbers (`NaN`, `Infinity`), `BigDecimal`/`BigInteger`, cyclic references, excessive nesting (`> 64`), non-`String` map keys, and arbitrary runtime objects fail fast with `IllegalArgumentException`.
  - **Before:** `val count = payload as Int` (or `map["count"] as Int`).
  - **After:** `val count = (map["count"] as Number).toInt()` or use `@Serializable` classes with `PayloadCodec.toPayload(...)` and `ExecutionContext.decodePayload<MyPayload>()`.
- **`HikariCP` removed from `khrona-store-jdbc` runtime dependencies:** Supply any `javax.sql.DataSource` explicitly in your application dependencies (for example, `implementation("com.zaxxer:HikariCP:6.2.1")`).
- **Encapsulation and dependency boundaries:** `HandlerRegistry` is now `internal`; `cron-utils` is now `implementation` in `khrona-core`; `ktor-server-core` (`khrona-ktor`) and `lettuce-core` (`khrona-store-redis`) are declared as `api`.

## Upgrading to 0.6.0

**Breaking API change:** upgrade all Khrona modules together. Custom `JobStore` implementations and direct callers must update both `heartbeat` and `updateExecutionStatus` and recompile against these signatures:

```kotlin
suspend fun heartbeat(id: UUID, workerId: String, leaseDuration: java.time.Duration): Boolean
suspend fun updateExecutionStatus(
    id: UUID,
    status: ExecutionStatus,
    error: String? = null,
    workerId: String? = null
): Boolean
```

For `heartbeat`, the store must atomically check that the execution is `CLAIMED` or `RUNNING`, belongs to `workerId`, and has an unexpired lease before extending it. Return `false` without changing the execution if any check fails. For `updateExecutionStatus`, when `workerId` is non-null, the store must atomically verify that the execution is currently active (`CLAIMED` or `RUNNING`) and owned by `workerId`, clearing claim metadata (`workerId`, `startedAt`, `expiresAt`) when releasing back to `PENDING`, and return `true` only when the transition was applied. The scheduler supplies a unique per-claim token (`<workerId>:<claimId>`) on every claim, heartbeat, and status transition, and only schedules retries or next recurring runs when the status transition succeeds.

Legacy custom dialects that only implement `listEligibleExecutionsSql()` remain supported. When filtering by registered job IDs, JDBC expands the legacy query as needed and applies the result limit to matching executions. For large shared backlogs, override `listEligibleExecutionsSql(jobIdCount)` to filter in SQL, binding the job IDs between the two time parameters and the final limit parameter.

**Breaking `JdbcDialect.heartbeatSql()` parameter contract:** `JdbcJobStore.heartbeat` now binds four positional `?` parameters in order: `(1) new expires_at (Timestamp)`, `(2) execution id (String)`, `(3) claimed_by / workerId (String)`, and `(4) current timestamp now (Timestamp)`. Custom `JdbcDialect` implementations that still return a two-parameter SQL statement will compile but fail at runtime when binding parameters 3 and 4; update `heartbeatSql()` to match:

```sql
UPDATE khrona_executions SET expires_at = ?
WHERE id = ? AND claimed_by = ? AND expires_at > ? AND (status = 'CLAIMED' OR status = 'RUNNING')
```

**Expired leases cannot be revived by heartbeat**, even when nobody has reclaimed the execution yet. A rejected renewal makes the scheduler request cooperative cancellation of the handler. A GC pause, slow database, or Redis outage that exceeds the remaining lease can therefore cancel otherwise healthy work. The default heartbeat interval is half the lease duration, leaving roughly `executionLeaseDuration - heartbeatInterval` for delays after a heartbeat becomes due. Choose a lease that accommodates expected pauses and storage latency. The scheduler starts its local lease budget before sending each claim or renewal request, so a delayed response cannot extend ownership. Its watchdog also bounds that budget with monotonic elapsed time, so a stalled or backward-moving wall clock cannot delay local expiration. Cancellation remains cooperative; handlers must still protect external side effects with idempotency.

Redis also requires an unexpired entry in the corresponding claimed/running sorted set; a missing entry causes renewal to fail.

## Quick Start (In-Memory)

The fastest way to get started with Ktor using ephemeral in-memory storage. This snippet is self-contained and ready to run. If your project was generated by [start.ktor.io](https://start.ktor.io), `main()` lives in `main.kt` and calls `Application::rootModule` in `Application.kt` — place the `install(Khrona)` and `launch { scheduler { ... } }` blocks inside `rootModule()`.

```kotlin
package com.example

import io.khrona.ktor.*
import io.khrona.store.memory.MemoryJobStore
import io.ktor.server.application.*
import io.ktor.server.engine.*
import io.ktor.server.netty.*
import kotlinx.coroutines.launch
import kotlin.time.Duration.Companion.minutes

fun main() {
    embeddedServer(Netty, port = 8080, module = Application::module).start(wait = true)
}

fun Application.module() {
    install(Khrona) {
        store = MemoryJobStore()
    }

    launch {
        scheduler {
            job("heartbeat") {
                every(1.minutes)
                execute {
                    println("Khrona is alive!")
                }
            }
        }
    }
}
```

## Persistent Storage (JDBC)

For production use, jobs should persist across application restarts.

```kotlin
import io.khrona.ktor.*
import io.khrona.store.jdbc.JdbcJobStore
import io.khrona.store.jdbc.PostgresDialect // Or MySqlDialect, H2Dialect, OracleDialect
import io.ktor.server.application.*
import kotlinx.coroutines.runBlocking

val store = JdbcJobStore(dataSource, PostgresDialect())
runBlocking { store.migrate() }

install(Khrona) {
    this.store = store
}
```

`migrate()` is suspend and fail-fast: schema errors are surfaced during startup instead of being silently ignored. Re-running migration is idempotent for the built-in schema and indexes.

### Flyway-managed schema

If your application already uses Flyway, create Khrona's JDBC tables through a normal Flyway migration and skip `store.migrate()` during startup. This keeps schema ownership in one place while still using `JdbcJobStore` at runtime.

Create a migration such as `src/main/resources/db/migration/V1__create_khrona_tables.sql`:

```sql
CREATE TABLE IF NOT EXISTS khrona_jobs (
    id VARCHAR(255) PRIMARY KEY,
    definition_json TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS khrona_executions (
    id VARCHAR(36) PRIMARY KEY,
    job_id VARCHAR(255) NOT NULL,
    status VARCHAR(50) NOT NULL,
    scheduled_at TIMESTAMP NOT NULL,
    started_at TIMESTAMP,
    completed_at TIMESTAMP,
    claimed_at TIMESTAMP,
    claimed_by VARCHAR(255),
    expires_at TIMESTAMP,
    attempt INT DEFAULT 0,
    error TEXT,
    payload_json TEXT,
    lock_key VARCHAR(255),
    correlation_id VARCHAR(255),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_khrona_executions_status_scheduled
    ON khrona_executions(status, scheduled_at);

CREATE INDEX IF NOT EXISTS idx_khrona_executions_lock_status_expires
    ON khrona_executions(lock_key, status, expires_at);

CREATE INDEX IF NOT EXISTS idx_khrona_executions_status_expires
    ON khrona_executions(status, expires_at);

CREATE INDEX IF NOT EXISTS idx_khrona_executions_status_completed
    ON khrona_executions(status, completed_at);
```

Run Flyway before installing `Khrona`, then construct the store without calling `migrate()`:

```kotlin
val store = JdbcJobStore(dataSource, PostgresDialect())

install(Khrona) {
    this.store = store
}
```

The SQL above matches the built-in `khrona/migrations/V1__baseline.sql` resource used by `store.migrate()`. Adapt the column types for databases that need dialect-specific changes, such as using `CLOB` instead of `TEXT` on Oracle or `DATETIME(6)` instead of `TIMESTAMP` on MySQL. See [docs/upgrades.md](docs/upgrades.md) for versioned migration and externally managed schema guidance.

## Persistent Storage (Redis)

Redis can be used as a full `JobStore` when low-latency distributed coordination is preferred over JDBC. The Redis store persists job definitions and executions, uses sorted sets for bounded polling and lease recovery, and uses Lua scripts for atomic claim and replacement transitions.

```kotlin
import io.khrona.store.redis.RedisJobStore
import io.khrona.store.redis.RedisJobStoreConfig
import java.time.Duration

val store = RedisJobStore(
    RedisJobStoreConfig(
        redisUri = "redis://localhost:6379",
        namespace = "khrona-prod",
        commandTimeout = Duration.ofSeconds(2),
        autoReconnect = true,
        requestQueueSize = 10_000
    )
)

install(Khrona) {
    this.store = store
}
```

### Local Redis for Development

Start Redis with the included scripts. It uses settings that match Khrona's scheduler durability expectations: append-only persistence, periodic snapshots, `noeviction`, and a local development password.

```bash
./docker-start.sh
```

Use this URI with the container above:

```kotlin
val store = RedisJobStore(
    RedisJobStoreConfig(
        redisUri = "redis://:khrona_dev_password@localhost:6379/0",
        namespace = "khrona-local",
        commandTimeout = Duration.ofSeconds(2),
        requestQueueSize = 1_000
    )
)
```

Check logs or stop the container:

```bash
docker compose logs redis
./docker-stop.sh
```

For a full cleanup (removing volumes and data):

```bash
docker compose down -v
```

For a no-password quick smoke test, remove `--requirepass` from `docker-compose.yml` and use `redis://localhost:6379/0`. Do not use that setup for shared environments.

Use Redis URI features for security and topology:

- AUTH / ACL: `redis://username:password@redis.example.com:6379`
- TLS: `rediss://redis.example.com:6380`
- Database selection: `redis://localhost:6379/1`

Operational requirements:

- Enable Redis persistence (`AOF` or appropriate `RDB`) if scheduled state must survive Redis restarts.
- Do not use an eviction policy that can evict Khrona keys. Prefer dedicated Redis memory or `noeviction` for scheduler data.
- Keep `namespace` unique per environment or tenant to avoid cross-application key collisions. Use `RedisJobStoreConfig.clusterNamespace("khrona-prod")` (`"{khrona-prod}"`) when routing through a single-slot Redis Cluster proxy so all store keys hash to the same slot.
- Redis `OOM` responses are mapped to `KhronaRedisOomException` for explicit alerting and diagnosis when `maxmemory-policy noeviction` is reached.
- Automated terminal-execution cleanup runs in the background according to your configured `retention` policy (default: 14 days, purging `SUCCESS`, `FAILED`, `MISFIRED`, and `SUPERSEDED` records). `DEAD_LETTERED` records are preserved by default for operator review.

## MySQL 8 & Multi-Node Testing

Khrona is designed to scale across multiple instances. Use a persistent store to coordinate work.

### Local Multi-Instance Setup
To test distributed locking and claiming locally, start a MySQL container:

```bash
docker run -d --name khrona-mysql \
  -e MYSQL_DATABASE=khrona_db \
  -e MYSQL_USER=khrona_user \
  -e MYSQL_PASSWORD=khrona_password \
  -e MYSQL_ROOT_PASSWORD=root \
  -p 3306:3306 mysql:8.0
```

To stop and clean up:
```bash
docker stop khrona-mysql && docker rm khrona-mysql
```

Run two instances of your app in different terminals:
```bash
# Terminal 1
NODE_NAME=node-1 ./gradlew run

# Terminal 2
NODE_NAME=node-2 ./gradlew run
```
Only one node will claim and execute the job at a time if `concurrencyPolicy = ConcurrencyPolicy.FORBID` is used.

## End-to-End Dockerized Ktor Tests

Khrona includes an opt-in end-to-end test suite (`@Tag("e2e")`) that is excluded from standard `./gradlew test` runs. For each backend (`MemoryJobStore`, `JdbcJobStore` with PostgreSQL, and `RedisJobStore`), the suite:

1. Publishes all Khrona modules (`khrona-core`, `khrona-ktor`, `khrona-store-memory`, `khrona-store-jdbc`, `khrona-store-redis`, `khrona-observability`) to `mavenLocal()`.
2. Starts a Docker container and scaffolds a brand-new Ktor application from scratch using the official Ktor CLI generator (`ktor new`).
3. Configures `khrona-ktor` and the target `JobStore` inside the generated project, boots the Ktor server (`./gradlew run`), and verifies one-time/interval/manual execution, cron registration, structured payloads, MDC `correlationId` propagation, retries, timeouts (`DEAD_LETTERED`), concurrency policies (`FORBID`, `REPLACE`), misfire handling (`IGNORE`), retention cleanup, stale recovery, and lease/status-transition fencing over HTTP.

Run the E2E suite on demand (requires Docker):

```bash
./gradlew :khrona-ktor:e2eTest
```

See the [API and compatibility policy](docs/api-and-compatibility.md) for the supported public API, payload rules, and deprecation policy, and the [1.0 readiness notes](docs/1.0-readiness.md) for the six remaining acceptance areas, the current E2E coverage and its limits, and planned generated-app upgrade, observability, and management scenarios.

## Performance Benchmark Suite

Khrona includes an opt-in polling CPU and memory benchmark suite (`@Tag("perf")`) across `khrona-core` (baseline loop overhead), `khrona-store-jdbc` (H2, PostgreSQL, and MySQL via Testcontainers), and `khrona-store-redis` (Redis via Testcontainers). These tests are excluded from default `./gradlew test` runs.

Run all performance benchmarks or target an individual module on demand:

```bash
# Run all performance benchmark suites
./gradlew perfTest

# Or run a specific module's benchmark suite
./gradlew :khrona-core:perfTest
./gradlew :khrona-store-jdbc:perfTest
./gradlew :khrona-store-redis:perfTest
```

## Advanced Configuration

### Retry Policies
Handle failures gracefully with configurable exponential backoff.

```kotlin
job("payment-sync") {
    every(1.hours)
    retry {
        maxAttempts = 5
        initialDelay = 10.seconds
        maxDelay = 1.hours
        factor = 2.0 // Exponential growth
        jitter = 0.1 // 10% randomization
    }
    execute {
        // Sync logic that might fail
    }
}
```

### Concurrency & Locking
Prevent a job from running if a previous execution is still active globally. `lockKey` defaults to the job ID.

```kotlin
job("heavy-task") {
    every(5.minutes)
    // FORBID: Skip the new run if the old one is still active
    // REPLACE: Claim the new run, then supersede and cancel older active runs for the same lock
    concurrencyPolicy = ConcurrencyPolicy.REPLACE 
    
    timeout = 15.minutes // Enforced via coroutine withTimeout
    
    execute {
        // Safe, bound execution with automatic cancellation support
    }
}
```

### Long-Running Jobs, Timeouts, and Restarts
`timeout` is optional. If a job does not set a timeout, Khrona does not enforce a per-execution runtime limit while the application process is alive. The handler can keep running until it completes, fails, the scheduler is stopped, or the coroutine is cancelled by the host application.

For long-running jobs, set a timeout slightly above the expected maximum runtime so a stuck handler does not stay `RUNNING` forever:

```kotlin
job("long-report") {
    once()
    timeout = java.time.Duration.ofHours(21)

    execute {
        // Expected to complete within about 20 hours
    }
}
```

Persistent stores such as `JdbcJobStore` keep execution state across application restarts. If the application crashes or restarts while a job is `CLAIMED` or `RUNNING`, heartbeats stop, the execution lease eventually expires, and the scheduler can pick the execution up again after restart. This starts the handler again from the beginning; Khrona does not resume from the last line of code that ran.

If the configured store changes, subsequent polls and registrations use the new store. Executions already claimed keep using their original store for heartbeat, completion, retries, and shutdown release. Keep the original store open until that work finishes. Changing the store does not migrate existing job definitions or pending executions.

Design long-running handlers to be idempotent, checkpoint progress externally, or split the work into smaller executions. This avoids duplicate side effects when a restarted or reclaimed execution runs again.

### Graceful Shutdown and Cancellation
`scheduler.stop()` is a suspend function that performs a graceful shutdown:

1. It cancels the scheduler polling loop so no new executions are claimed.
2. It waits for currently active job handlers to finish.
3. If active handlers do not finish before `shutdownTimeout`, it cancels the remaining job coroutines.
4. It releases any still-active executions owned by this scheduler from `CLAIMED` or `RUNNING` back to `PENDING`, so another scheduler can pick them up later.

`shutdownTimeout` defaults to 25 seconds and can be configured on the scheduler:

```kotlin
val config = Khrona {
    store = MemoryJobStore()
    shutdownTimeout(20.seconds)
}
```

If you run Khrona in Kubernetes, keep `shutdownTimeout` lower than the pod's `terminationGracePeriodSeconds`. For example, with Kubernetes' common 30 second grace period, a 20-25 second Khrona shutdown timeout leaves time for cancellation handlers, status updates, connection cleanup, and process exit before the container is killed.

Cancellation is cooperative. Timeouts, `ConcurrencyPolicy.REPLACE`, heartbeat loss, and `scheduler.stop()` timeout cancellation all use coroutine cancellation. A manually triggered execution can also cause an older active execution to be cancelled when the job uses `ConcurrencyPolicy.REPLACE` and the new execution is claimed. Handlers that call cancellable suspending APIs such as `delay`, Ktor HTTP clients, or database drivers with coroutine support will receive `CancellationException` and can clean up in `try/finally` or `catch` blocks:

```kotlin
job("sync-report") {
    every(15.minutes)
    timeout = 10.minutes

    execute {
        try {
            runReportSync()
        } finally {
            closeTemporaryResources()
        }
    }
}
```

Blocking or non-cooperative code is not forcibly interrupted by coroutine cancellation. For long-running handlers, prefer cancellable suspending APIs. For CPU-bound or loop-based handlers, call `kotlinx.coroutines.ensureActive()` or `yield()` at safe points so cancellation from timeouts, `ConcurrencyPolicy.REPLACE`, `stopExecution`, or forced shutdown after `shutdownTimeout` can be observed promptly.

Handlers also run with an `ExecutionContext` receiver exposing `executionId`, `jobId`, `attempt`, `scheduledAt`, `payload`, `correlationId`, and `checkpoint()`:

```kotlin
job("sync-orders") {
    every(1.minutes)
    execute {
        val batch = fetchBatch(executionId, attempt)
        checkpoint() // Stops cleanly if scheduler.stop() / ApplicationStopping has started
        writeBatch(batch)
    }
}
```

- **`checkpoint()` vs `ensureActive()`:** `checkpoint()` is a cooperative graceful-shutdown safe point. During normal execution it returns immediately; once `scheduler.stop()` or Ktor `ApplicationStopping` begins graceful shutdown, `checkpoint()` throws `ShutdownCheckpointException` and releases the execution back to `PENDING` (without marking it `SUCCESS` or terminal `CANCELLED`) so durable stores can resume it on another node or after restart without waiting for lease expiry. Coroutine cancellation checks (`ensureActive()`, `yield()`) still govern timeouts, `REPLACE`, local `stopExecution`, and forced cancellation after `shutdownTimeout`.
- **Identifier stability & application progress:** Initial runs start at `attempt = 0`. A retry allocates a new `executionId` with an incremented `attempt` while preserving `correlationId`; a lease reclaim after worker crash or checkpoint release reuses the same `executionId` and `attempt`. Keep side effects idempotent, and persist any application-specific progress/cursor state in application-owned storage keyed by `executionId` or a business key.

### Structured Payloads
Khrona preserves JSON-compatible payload structure when using persistent storage (JDBC). Maps, Lists, strings, numbers, booleans, and nested combinations round-trip through `payload_json`.

Malformed persisted payload JSON fails fast when an execution is loaded, so corrupt or manually edited payload data is surfaced at the store boundary instead of being passed to job handlers as a raw string.

> For custom classes, pass an explicit JSON-compatible representation today. Payload schema/version helpers are planned as a future hardening area.

```kotlin
// Triggering with a complex payload
scheduler.trigger("report-job", payload = mapOf(
    "id" to 123,
    "filters" to listOf("ACTIVE", "PENDING")
))

// Inside the job handler, the structure is preserved
execute { payload ->
    val data = payload as Map<*, *>
    val id = data["id"] as Long
}
```

### Automated Retention and Execution Cleanup
In production, persistent stores continuously accumulate completed executions. To prevent database bloat and performance degradation, Khrona includes automated, bounded execution cleanup enabled by default.

- **Default retention period:** 14 days (`maxAge = 14.days`).
- **Cleanup interval & jitter:** Runs once per hour (`cleanupInterval = 1.hours`) with 10% startup and per-interval jitter (`cleanupJitter = 0.1`) to avoid multi-node thundering herds. PostgreSQL, MySQL, and Oracle use `FOR UPDATE SKIP LOCKED`, and `RedisJobStore` coordinates cleanup with a short-lived distributed lock.
- **Batch limit:** 1000 records per batch (`batchSize = 1000`) to prevent large database locks and replication lag.
- **Default statuses purged:** `SUCCESS`, `FAILED` (intermediate retries), `MISFIRED`, and `SUPERSEDED`.
- **Audit safety:** `DEAD_LETTERED` records are **never deleted automatically by default**, ensuring permanent failures remain available for operator diagnosis.

Configure or disable retention in `Khrona`:

```kotlin
val config = Khrona {
    store = JdbcJobStore(dataSource)

    retention {
        enabled = true                       // true by default
        maxAge = 7.days                      // purge older than 7 days
        cleanupInterval = 30.minutes         // run cleanup every 30 minutes
        cleanupJitter = 0.1                  // 10% startup & interval randomization
        batchSize = 500                      // bounded batch size

        // Optionally include DEAD_LETTERED if you wish to purge dead-lettered jobs:
        // statuses = setOf(
        //     ExecutionStatus.SUCCESS,
        //     ExecutionStatus.FAILED,
        //     ExecutionStatus.MISFIRED,
        //     ExecutionStatus.SUPERSEDED,
        //     ExecutionStatus.DEAD_LETTERED
        // )
    }
}
```

To disable automatic cleanup (e.g. if using external table partitioning or custom database maintenance jobs):

```kotlin
val config = Khrona {
    store = JdbcJobStore(dataSource)
    retention { enabled = false }
}
```

### Misfire Policies
Define what happens if a job misses its scheduled time (e.g., due to downtime).

`MisfirePolicy.FIRE_NOW` is the default. When an execution is older than `misfireThreshold`, Khrona runs that delayed execution as soon as it is claimed:

```kotlin
job("report") {
    cron("0 0 * * *")
    // misfirePolicy defaults to MisfirePolicy.FIRE_NOW
    execute { ... }
}
```

Misfire policies apply to persisted executions that already exist in the store. They do not make a newly registered cron job catch up earlier schedule times. For example, if a job with `cron("54 10 * * *")` is first registered at 22:54 UTC, Khrona schedules the next 10:54 UTC occurrence, usually tomorrow. It does not fire immediately unless an execution for today at 10:54 UTC was already persisted and is now late.

Set `MisfirePolicy.IGNORE` when missed executions should be skipped instead:

```kotlin
job("report") {
    cron("0 0 * * *")
    misfirePolicy = MisfirePolicy.IGNORE // Skip if more than 60s late
    execute { ... }
}
```

For cron jobs, `IGNORE` marks the delayed execution as `MISFIRED` and schedules the next cron occurrence after the current time. If the cron trigger has a timezone, that next occurrence is calculated using the configured timezone and then stored as a UTC `Instant`.

### Correlation ID & Observability
Khrona automatically manages `correlationId` propagation via Slf4j MDC, making it easy to trace a specific job execution across your logs.

- **Uniqueness**: Every new recurring run or manual trigger gets a unique `correlationId`.
- **Retries**: Retries of a failing execution **share the same ID**, allowing you to trace the entire lifecycle of a specific attempt.
- **Propagation**: If you register or trigger a job from a context that already has a `correlationId` in the MDC (like a Ktor request), Khrona will capture and use it.

To show the ID in your logs, update your `logback.xml` pattern to include `%X{correlationId}`:

```xml
<pattern>%d{HH:mm:ss.SSS} [%thread] %-5level %logger - [%X{correlationId}] %msg%n</pattern>
```

#### Zero-Dependency Observer SPI (`KhronaObserver`)

`khrona-core` exposes `KhronaObserver` with zero external telemetry dependencies. All observer callbacks are exception-isolated and logged rather than aborting job execution, heartbeats, or the polling loop. Multiple observers can be composed cleanly via `addObserver(...)` / `CompositeKhronaObserver`, and any `JobStore` can be wrapped with `.observedBy(observer)` (`ObservableJobStore`) to emit per-operation `onStoreOperation` timing and failure events.

```kotlin
import io.khrona.core.*
import io.khrona.store.memory.MemoryJobStore

val customObserver = object : KhronaObserver {
    override fun onExecutionCompleted(
        context: ExecutionContext,
        outcome: ExecutionOutcome,
        duration: java.time.Duration,
        errorType: String?
    ) {
        println("job=${context.jobId} outcome=$outcome duration=$duration errorType=$errorType")
    }
}

val config = Khrona {
    store = MemoryJobStore().observedBy(customObserver)
    addObserver(customObserver)
}
```

#### Micrometer and OpenTelemetry (`khrona-observability`)

Add `khrona-observability` alongside the telemetry stack your application uses (`khrona-observability` declares Micrometer and OpenTelemetry as `compileOnly` so consumers only pull the stack they configure). Note that `OpenTelemetryKhronaObserver` requires **`io.opentelemetry:opentelemetry-extension-kotlin`** at runtime for coroutine trace propagation (`asContextElement()`):

```kotlin
// build.gradle.kts
dependencies {
    implementation("io.github.juniormichieletto:khrona-observability:1.0.0-rc.1")

    // If using MicrometerKhronaObserver:
    implementation("io.micrometer:micrometer-core:1.18.1")

    // If using OpenTelemetryKhronaObserver (both API and Kotlin extension are required at runtime):
    implementation("io.opentelemetry:opentelemetry-api:1.69.1")
    implementation("io.opentelemetry:opentelemetry-extension-kotlin:1.69.1")
}
```

```kotlin
import io.khrona.core.*
import io.khrona.observability.MicrometerKhronaObserver
import io.khrona.observability.OpenTelemetryKhronaObserver
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import io.opentelemetry.api.GlobalOpenTelemetry

val micrometerObserver = MicrometerKhronaObserver(meterRegistry)
val otelObserver = OpenTelemetryKhronaObserver(GlobalOpenTelemetry.get())

val config = Khrona {
    store = baseStore.observedBy(micrometerObserver)
    addObserver(micrometerObserver)
    addObserver(otelObserver) // Creates "khrona.job.execute" spans and propagates coroutine context
}

// On application shutdown, close OpenTelemetryKhronaObserver to unregister its dead-letter gauge callback:
// otelObserver.close()
```

To keep time-series cardinality strictly bounded, built-in metric tags/attributes only use bounded dimensions (`job_id`, `outcome`, `error_type`, `reason`, `policy`, `operation`, `status`, `clean`). Unbounded identifiers (`executionId`, `correlationId`, `workerId`, dynamic `lockKey`, and raw error messages) never appear as metric labels and belong exclusively in logs and `OpenTelemetryKhronaObserver` trace spans (`khrona.execution.id`, `khrona.job.id`, `khrona.attempt`, `khrona.scheduled_at`, `khrona.correlation_id`).

#### Health, Readiness, and Outage Recovery

Call `scheduler.health()` (`SchedulerHealth`) and `store.checkHealth()` (`StoreHealth`) to inspect both scheduler loop liveness and backing store connectivity:

- `STOPPED`: Before `start()`, while stopping, or after `stop()`.
- `STARTING`: After `start()` until the first poll cycle completes (unless the store is already unhealthy).
- `UP`: Store health check is `UP` and the polling loop is running without unrecovered failures (`isHealthy = true`, `isReady = true`).
- `DEGRADED`: Transient poll failures (`consecutivePollFailures > 0` below `healthPollFailureThreshold`) or poll-loop stalls while the store ping still succeeds (`isHealthy = true`, `isReady = false`).
- `DOWN`: Backing store health check returns `DOWN`, or `consecutivePollFailures >= healthPollFailureThreshold` (`isHealthy = false`, `isReady = false`).

Startup or mid-run store outages do not terminate the scheduler polling loop; once the backing store recovers, pending startup registration/seeding completes, `consecutivePollFailures` resets to `0`, and `scheduler.health()` transitions back to `UP`. Khrona intentionally does not bundle built-in HTTP endpoints, exporters, or authorization filters — host applications expose `/health`, `/ready`, and `/metrics` routes using their own Ktor routing and access policies:

```kotlin
routing {
    get("/health") {
        val h = application.plugin(Khrona).scheduler.health()
        val status = if (h.isHealthy) HttpStatusCode.OK else HttpStatusCode.ServiceUnavailable
        call.respondText(h.status.name, status = status)
    }
    get("/ready") {
        val h = application.plugin(Khrona).scheduler.health()
        val status = if (h.isReady) HttpStatusCode.OK else HttpStatusCode.ServiceUnavailable
        call.respondText(h.status.name, status = status)
    }
}
```

#### Error Diagnostics and Sensitive Data

Persisted failure diagnostics on `FAILED` / `DEAD_LETTERED` executions use `KhronaConfig.errorFormatter` (`ErrorDiagnosticFormatter`), defaulting to bounded `"ClassSimpleName: message"` (or `"ClassSimpleName"` when `message` is null/blank) capped at 512 characters. Supply a custom `ErrorDiagnosticFormatter` when you need redaction, and avoid embedding secrets, credentials, or PII in exception messages or serialized job payloads:

```kotlin
val config = Khrona {
    store = baseStore
    errorFormatter = ErrorDiagnosticFormatter { error ->
        ErrorDiagnosticFormatter.DEFAULT.format(error)
            .replace(Regex("Bearer\\s+[A-Za-z0-9._-]+"), "Bearer [REDACTED]")
    }
}
```

## Manual Control (Standalone)

You can also run Khrona outside of Ktor. Note that registration and triggering are **suspend** functions for better error handling and observability.

```kotlin
import io.khrona.core.*
import io.khrona.store.memory.MemoryJobStore
import kotlinx.coroutines.runBlocking
import kotlin.time.Duration.Companion.seconds

val config = Khrona {
    store = MemoryJobStore()
    pollingInterval(5.seconds)
}

val scheduler = Scheduler(config)
scheduler.start()

runBlocking {
    // Register jobs dynamically (suspend function)
    scheduler.registerJob(job("one-time-task") {
        once()
        execute { println("Hello!") }
    })

    // Manually trigger an existing job (suspend function)
    scheduler.trigger("one-time-task", payload = "Ad-hoc data")

    // Stop cleanly
    scheduler.stop()
}
```

### Job Management API

`Scheduler` exposes reusable core functions in `khrona-core` that host applications can wrap in their own REST routes, admin tools, CLIs, or internal tooling. Khrona intentionally does not ship built-in admin routes, dashboards, admin UI, or authorization policies; host applications own those surfaces.

```kotlin
val jobs: List<JobOverview> = scheduler.listJobOverviews()
val report: JobOverview? = scheduler.getJobOverview("daily-report")
val history: List<JobExecution> = scheduler.listJobHistory("daily-report", limit = 50)
val deadLetters: List<JobExecution> = scheduler.listExecutions(
    JobExecutionQuery(
        statuses = setOf(ExecutionStatus.DEAD_LETTERED),
        limit = 100
    )
)

val started: JobControlResult = scheduler.startJob("daily-report", payload = mapOf("source" to "admin"))

scheduler.pauseJob("daily-report")
// Pending work is retained but not claimed or executed while paused.
scheduler.resumeJob("daily-report")

val stoppedJob: JobControlResult = scheduler.stopJob("daily-report")
val stoppedExec: JobControlResult = scheduler.stopExecution(executionId)
// Stop is local to this scheduler instance and persists ExecutionStatus.CANCELLED.

// Dead-letter inspection and replay
val dlqItems: List<JobExecution> = scheduler.listDeadLetters(jobId = "daily-report", limit = 50)
val dlqCount: Long = scheduler.countDeadLetters("daily-report")
val replayResult: DeadLetterReplayResult = scheduler.replayDeadLetter(
    executionId = dlqItems.first().id,
    actor = "oncall-operator",
    reason = "Upstream API restored"
)
val batchReplay: DeadLetterBatchReplayResult = scheduler.replayDeadLetters(
    jobId = "daily-report",
    limit = 25,
    actor = "oncall-operator",
    reason = "Batch replay"
)

// Removed-handler reconciliation & tombstoning
val unregistered: List<UnregisteredJob> = scheduler.listUnregisteredJobs()
val reconciliation: ReconciliationResult = scheduler.reconcileUnregisteredJobs(
    action = ReconciliationAction.TOMBSTONE,
    jobIds = unregistered.map { it.jobId }.toSet(),
    reason = "Removed in deploy 2026.11"
)
```

- **Status-derived progress:** `JobOverview.progress` (`JobProgress`) is derived solely from persisted `JobExecution` state (`latestExecution`, `nextPendingExecution`, `activeExecutions`, and `countsByStatus`), plus `paused`, `tombstoned`, and `hasLocalHandler` (whether this scheduler process has a registered handler for the job).
- **Persistent pause/resume:** Jobs can also start paused via `paused = true` in the DSL. `pauseJob` and `resumeJob` persist `JobDefinition.paused` in the configured `JobStore`, so all scheduler instances sharing the store observe pause state and skip claiming or misfire-marking paused jobs while retaining pending executions.
- **Local stop scope:** `stopExecution` and `stopJob` only cancel executions currently active on the calling scheduler instance and persist terminal `ExecutionStatus.CANCELLED` (releasing any held lock). Unknown, terminal, `PENDING`, or remotely owned executions return `JobControlResult(success = false, reason = ...)` without altering remote state; cross-node stop requires a later command-channel design.
- **Dead-letter inspection & replay (`listDeadLetters`, `countDeadLetters`, `getDeadLetter`, `replayDeadLetter`, `replayDeadLetters`):** Replaying a `DEAD_LETTERED` execution atomically transitions the source execution to terminal `ExecutionStatus.REPLAYED` with an audit suffix in `error` (and emits `KhronaObserver.onDeadLetterReplayed` + `ScheduleReason.DEAD_LETTER_REPLAY`), while persisting a brand-new `PENDING` execution (`attempt = 0`, preserved `payload` and `correlationId`). Duplicate or concurrent replays of the same dead letter are atomically rejected, and replaying is blocked for `tombstoned` jobs (while `paused` jobs queue as `PENDING` until resumed). By default, `REPLAYED` executions remain excluded from automatic retention cleanup unless added explicitly to `RetentionPolicy.statuses`.
- **Removed-handler reconciliation & tombstoning (`listUnregisteredJobs`, `tombstoneJob`, `restoreJob`, `purgeTombstonedJob`, `reconcileUnregisteredJobs`):** `tombstoneJob` marks `JobDefinition.tombstoned = true`, cancels `PENDING` executions, and blocks future claiming, seeding, manual triggers, retries, recurring follow-ups, and DLQ replays while preserving historical executions (unlike `purgeTombstonedJob` / `ReconciliationAction.PURGE_IF_EMPTY`, which require zero remaining executions). Calling `restoreJob` clears the tombstone and re-seeds if a local handler is registered.
  - *Heterogeneous cluster note:* `listUnregisteredJobs()` and `reconcileUnregisteredJobs()` only inspect local handler registrations in the calling `Scheduler`. In deployments where specialized worker nodes register disjoint job sets, confirm a job is globally decommissioned (or pass explicit `jobIds`) before tombstoning or purging.
- **Handler type note:** `JobHandler` is `suspend ExecutionContext.(payload: Any?) -> Unit`. Standard DSL lambdas (`execute { ... }` / `execute { payload -> ... }`) remain source-compatible; callers storing or passing pre-typed `suspend (Any?) -> Unit` function variables should update their parameter/variable type to `JobHandler`.

See `.specs/features/job-management-core-api/` and `.specs/features/ops-dlq-and-reconciliation/` for specification and design notes.

## Trigger Formats

### Cron Trigger (Unix Format)
Khrona uses the standard **Unix 5-field format**: `min hour dom month dow`.

`cron(expression)` is evaluated in **UTC** by default:

```kotlin
job("daily-report") {
    cron("0 9 * * *")
    execute { ... }
}
```

Pass a `ZoneId` when the cron expression should follow a local wall-clock schedule:

```kotlin
import java.time.ZoneId

job("weekday-report") {
    cron("0 9 * * 1-5", ZoneId.of("America/New_York"))
    execute { ... }
}
```

- `* * * * *` : Every minute
- `0 * * * *` : Every hour
- `30 5 * * 1` : Every Monday at 05:30 UTC
- `0 9 * * 1-5` with `ZoneId.of("America/New_York")` : Every weekday at 09:00 New York local time

Khrona still stores and compares scheduled executions as UTC `Instant`s. The timezone only controls how cron wall-clock fields are interpreted before the next run is converted back to an `Instant`. Around daylight saving changes, schedules follow the local wall-clock rules for the configured zone; skipped or repeated local times use cron-utils' `ZonedDateTime` behavior.

### Interval Trigger
Use Kotlin's `Duration` for human-readable intervals:
- `every(30.seconds)`
- `every(1.hours)`

## Architecture at a Glance

```mermaid
graph TD
    subgraph "Client Layer"
        DSL[Kotlin DSL] --> Ktor[Ktor Plugin]
    end

    subgraph "Core Engine"
        Sch[Scheduler] --> Workers[Execution Coroutines]
        Sch --> Retention[Retention & Cleanup]
        Workers --> Heartbeat[Heartbeat Manager]
    end

    subgraph "Storage Layer (SPI)"
        Store[JobStore Interface]
        Memory[MemoryJobStore] --- Store
        JDBC[JdbcJobStore] --- Store
        Redis[RedisJobStore] --- Store

        subgraph "JDBC Dialects"
            JDBC --- Postgres[PostgreSQL]
            JDBC --- MySql[MySQL 8]
            JDBC --- Oracle[Oracle]
            JDBC --- H2[H2]
        end

        Redis --- RedisDB[Redis]
    end

    DSL --> Sch
    Sch <--> Store
    Retention --> Store
    Workers <--> Store
```

> For a detailed breakdown of the execution flow and sequence diagrams, see the [Full Architecture Document](.specs/codebase/ARCHITECTURE.md). For scheduler and database load guidance, see the [Performance Guide](.specs/codebase/PERFORMANCE.md).

## Job Execution Flow

The scheduler coordinates every execution through the configured `JobStore`. With `JdbcJobStore`, each store call shown below becomes a database query or update against `khrona_jobs` or `khrona_executions`. With `RedisJobStore`, the same contract is implemented with hashes, sorted sets, lock sets, and Lua scripts.

```mermaid
flowchart TD
    Start["Scheduler starts or job is registered"] --> SaveJob["Store job definition<br/>saveJob"]
    SaveJob --> FindFirst["Calculate first scheduled time"]
    FindFirst --> Existing{"Execution ID already exists?<br/>getExecution"}
    Existing -- "No" --> SavePending["Persist PENDING execution<br/>saveExecution"]
    Existing -- "Yes" --> PollWait
    SavePending --> PollWait["Wait for fixed polling interval"]
    Manual["Manual trigger(jobId, payload)"] --> LoadManual["Load job definition<br/>getJob"]
    LoadManual --> SaveManual["Persist immediate PENDING execution<br/>with a random ID<br/>saveExecution"]
    SaveManual --> PollWait

    PollWait --> RecoveryDue{"Stale recovery due?<br/>checked about once per minute"}
    RecoveryDue -- "Yes" --> Recover["Reset expired CLAIMED or RUNNING<br/>executions to PENDING<br/>resetExpiredExecutions"]
    RecoveryDue -- "No" --> CleanupDue{"Retention cleanup due?<br/>retentionPolicy.enabled & interval elapsed"}
    Recover --> CleanupDue
    CleanupDue -- "Yes" --> CleanupExec["Purge executions older than maxAge<br/>up to batchSize rows (max 5 batches)<br/>cleanupCompletedExecutions"]
    CleanupDue -- "No" --> Fetch
    CleanupExec --> Fetch["Fetch due work up to pollBatchSize<br/>PENDING or expired CLAIMED/RUNNING<br/>listEligibleExecutions"]

    Fetch --> Eligible{"Eligible execution found?"}
    Eligible -- "No" --> PollWait
    Eligible -- "Yes" --> Handler{"Local handler registered?"}
    Handler -- "No: another node may own the handler" --> NextEligible["Check next fetched execution"]
    Handler -- "Yes" --> FreshJob["Re-fetch latest job definition<br/>getJob"]

    FreshJob --> JobFound{"Job definition exists?"}
    JobFound -- "No" --> NextEligible
    JobFound -- "Yes" --> Misfire{"Older than misfireThreshold?"}
    Misfire -- "Yes + IGNORE" --> ClaimMisfire["Atomically claim ignored misfire<br/>claimExecution"]
    ClaimMisfire -- "Won claim" --> MarkMisfire["Mark MISFIRED and persist deterministic<br/>next run calculated from current time<br/>updateExecutionStatus + saveExecution"]
    ClaimMisfire -- "Lost claim" --> NextEligible
    Misfire -- "No or FIRE_NOW" --> Policy{"Concurrency policy"}
    MarkMisfire --> NextEligible

    Policy -- "ALLOW or REPLACE" --> Claim
    Policy -- "FORBID" --> PreLock{"Active unexpired lock exists?<br/>isLockHeld"}
    PreLock -- "Yes" --> NextEligible
    PreLock -- "No" --> Claim["Atomically claim with worker ID and lease<br/>PENDING or expired active -> CLAIMED<br/>claimExecution"]

    Claim --> Claimed{"Claim succeeded?"}
    Claimed -- "No: another node won" --> NextEligible
    Claimed -- "Yes + REPLACE" --> Supersede["Mark older active executions with same lock<br/>as SUPERSEDED and cancel local coroutines<br/>supersedeExecutionsByLockKey"]
    Claimed -- "Yes + ALLOW" --> Launch
    Claimed -- "Yes + FORBID" --> PostLock{"Does another active execution<br/>hold the same lock?<br/>isLockHeld excluding current ID"}
    Supersede --> Launch
    PostLock -- "Yes: race detected" --> Release["Release current claim back to PENDING<br/>updateExecutionStatus"]
    PostLock -- "No" --> Launch["Launch execution coroutine"]
    Release --> NextEligible

    Launch --> Running["Mark RUNNING<br/>updateExecutionStatus"]
    Running --> Heartbeat["While handler runs, extend lease periodically<br/>heartbeat"]
    Running --> Execute["Run handler<br/>optionally within timeout"]
    Heartbeat -- "Lease update rejected" --> Cancel["Cancel handler: execution was reclaimed,<br/>superseded, or lease expired"]

    Execute -- "Success" --> Success["Mark SUCCESS<br/>updateExecutionStatus"]
    Execute -- "Failure or timeout" --> Retry{"Retry attempts remain?"}
    Execute -- "Cancellation" --> Cancel
    Retry -- "Yes" --> Failed["Mark FAILED and persist a new<br/>PENDING retry with backoff"]
    Retry -- "No" --> Dead["Mark DEAD_LETTERED"]
    Success --> Recurring{"Recurring trigger has a next run?"}
    Dead --> Recurring
    Failed --> NextEligible
    Recurring -- "Yes" --> SaveNext["Persist next deterministic<br/>PENDING execution if absent"]
    Recurring -- "No" --> NextEligible
    SaveNext --> NextEligible
    Cancel --> NextEligible
    NextEligible --> MoreFetched{"More fetched executions?"}
    MoreFetched -- "Yes" --> Eligible
    MoreFetched -- "No: batch exhausted" --> PollWait
```

The lock is represented by active execution state, not by a separate scheduler-owned mutex. An execution holds its `lockKey` while it is `CLAIMED` or `RUNNING` and its lease is still valid. Heartbeats extend that lease. If a worker crashes or stops heartbeating, the execution expires and can be reclaimed; periodic stale recovery also moves expired active executions back to `PENDING`.

Recurring scheduling intentionally uses two reference points. When `MisfirePolicy.IGNORE` skips an overdue execution, Khrona calculates the replacement from the current time so it does not replay the missed cadence. After `SUCCESS` or terminal `DEAD_LETTERED` failure, Khrona calculates the next run from the previous `scheduledAt` value to preserve the recurring cadence.

For JDBC, the main database access points are:

- `listEligibleExecutions`: reads due `PENDING` rows and expired `CLAIMED` or `RUNNING` rows, ordered by `scheduled_at` and bounded by `pollBatchSize`.
- `claimExecution`: performs an atomic conditional update to `CLAIMED`; PostgreSQL and MySQL use `FOR UPDATE SKIP LOCKED` so only one competing worker wins.
- `isLockHeld`: checks for another unexpired `CLAIMED` or `RUNNING` row with the same `lock_key`.
- `heartbeat`: atomically updates `expires_at` only while the row remains `CLAIMED` or `RUNNING`, belongs to the requesting worker, and has an unexpired lease.
- `resetExpiredExecutions`: returns expired active rows to `PENDING` so work can resume after a crash or lost worker.
- `supersedeExecutionsByLockKey`: transactionally marks older active rows as `SUPERSEDED` for `ConcurrencyPolicy.REPLACE`.
- `cleanupCompletedExecutions`: purges terminal executions older than `maxAge` matching the configured retention statuses in bounded batches.

## Roadmap

- [x] **v0.1:** Core engine, Kotlin DSL, Ktor integration.
- [x] **v0.2:** Persistence support (Postgres, H2), retries, and dead-letter handling.
- [x] **v0.3:** Distributed execution, lease-based claiming, and concurrency policies.
- [x] **v0.3.3:** Reliability hardening (Registry, Timeouts, Atomic REPLACE).
- [x] **v0.4:** Redis-backed `JobStore` with atomic claiming, heartbeat, recovery, and lock semantics.
- [x] **v0.5.0:** JReleaser release flow, Flyway setup docs, misfire policy hardening.
- [x] **v0.5.1:** Execution retention & cleanup, Kotlin Duration DSL, streamlined quick-start docs.
- [x] **v0.6.0:** Breaking heartbeat ownership validation and expired-lease handling, atomic Lua scripts, and production-ready `RedisJobStore` graduation.
- [x] **v0.7.0:** Production readiness hardening (atomic follow-ups, initial seeding, query-side candidate filtering, dual-clock lease watchdog, dynamic store binding, bounded concurrency, MySQL DATETIME(6), UTC calendars).
- [x] **Core Job Management API & ExecutionContext:** `listJobOverviews`, `getJobOverview`, `listJobHistory`, `listExecutions`, `startJob`, persistent `pauseJob`/`resumeJob`, local `stopExecution`/`stopJob` (`ExecutionStatus.CANCELLED`), and `ExecutionContext` with cooperative shutdown `checkpoint()`.
- [x] **Observability & Health (OBS-1):** Zero-dependency `KhronaObserver` SPI, `ErrorDiagnosticFormatter` diagnostics/redaction, `ObservableJobStore`, `Scheduler.health()` & `JobStore.checkHealth()` readiness/recovery, and optional `khrona-observability` (`MicrometerKhronaObserver`, `OpenTelemetryKhronaObserver`).
- [ ] **Future:** Lock inspection, further production hardening, testkit improvements, adaptive delay, and cross-node stop.
- [ ] **v0.8:** Android SQLite storage support.

## License

Apache License 2.0
