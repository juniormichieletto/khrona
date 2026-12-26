# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.0.0-rc.1] - 2026-12-26

### Breaking Changes (Upgrading from `0.7.0`)
- **`MemoryJobStore` payload normalization:** `MemoryJobStore` now validates and normalizes payloads via `PayloadCodec` identically to `JdbcJobStore` and `RedisJobStore`:
  - `Byte`/`Short`/`Int` normalize to `Long`; `Float` normalizes to `Double`.
  - `Iterable` (including `Set`) becomes an unmodifiable `List<Any?>`; `Map<String, *>` becomes an unmodifiable `Map<String, Any?>`.
  - Non-finite numbers (`NaN`, `Infinity`), `BigDecimal`/`BigInteger`, cyclic references, excessive nesting (`> 64`), non-`String` map keys, and arbitrary runtime objects now fail fast with `IllegalArgumentException`.
  - **Before:** `val count = payload as Int` (or `map["count"] as Int`).
  - **After:** `val count = (map["count"] as Number).toInt()` or use `@Serializable` classes with `PayloadCodec.toPayload(...)` and `ExecutionContext.decodePayload<MyPayload>()`.
- **`HikariCP` removed from `khrona-store-jdbc` runtime dependencies:** Supply any `javax.sql.DataSource` explicitly in your application dependencies (e.g. `implementation("com.zaxxer:HikariCP:6.2.1")`).
- **Encapsulation & dependency boundaries:** `HandlerRegistry` is now `internal`; `cron-utils` is now `implementation` in `khrona-core`; `ktor-server-core` (`khrona-ktor`) and `lettuce-core` (`khrona-store-redis`) are declared as `api`.

### Added
- **Idempotent Manual Triggers:** Added binary-compatible overloads `Scheduler.trigger(jobId, payload, idempotencyKey)` and `Scheduler.startJob(jobId, payload, idempotencyKey)` plus `JobStore.saveExecutionIfAbsent(execution): Boolean` (with atomic implementations in `MemoryJobStore`, `JdbcJobStore`, and `RedisJobStore`, and observability pass-through in `ObservableJobStore`). Duplicate keys are scoped per `jobId`, reject blank keys, preserve the original execution/payload, and skip duplicate `onExecutionScheduled` notifications.
- **API-1 (Stable API & SPI):** Shared `PayloadCodec` (`normalize`, `encodeToJsonString`, `decodeFromJsonString`, `toPayload`, `fromPayload`), `ExecutionContext.decodePayload`, Kotlin ABI validation (`checkKotlinAbi` + checked-in `*/api/*.api` dumps), `:khrona-ktor:compatibilityTest`, and `docs/api-and-compatibility.md`.
- **UPG-1 (Safe Upgrades):** Immutable V1 baseline migration (`khrona/migrations/V1__baseline.sql`), `khrona_schema_history` tracking with SHA-256 checksum & baseline column validation, PostgreSQL `READ COMMITTED` advisory lock, MySQL session lock/UTC conversion, newer-schema-version tolerance, and `docs/upgrades.md`.
- **REL-1 (Release & Support Discipline):** Test/ABI/coverage/E2E/mutation-gated `.github/workflows/publish.yml`, `scripts/check-release-version.sh`, `scripts/verify-all.sh`, `SECURITY.md`, `.github/dependabot.yml`, `docs/support-matrix.md`, and `.agents/skills/khrona-verify/SKILL.md`.

### Fixed
- **Core & Ktor lifecycle hardening:** Preserved sub-second precision for `IntervalTrigger` deterministic IDs; synchronized `Scheduler.start()`/`stop()` transitions; ensured Ktor shutdown releases active claims on an independent scope when the application scope is already cancelled; serialized and validated `Application.scheduler { ... }` updates with rollback on registration failure; validated positive/non-negative durations in `IntervalTrigger` and `KhronaConfig`; coerced positive sub-millisecond `JobDefinition.timeout` values to at least `1ms`.
- **Storage reliability & fencing:** Wrapped Redis Lua `cjson.decode` calls in `pcall` with warning logs and corrupt-entry eviction; replaced full-index `ZRANGE` scans in `SEED_INITIAL_EXECUTION_SCRIPT` and `CANCEL_PENDING_BY_JOB_SCRIPT` with per-job `job-pending`/`job-active` Redis SET indexes; enforced Redis server time (`redis.call('TIME')`) for claim/reset/completion checks; enforced `expires_at > now` stale-worker completion fencing across `MemoryJobStore`, `JdbcJobStore`, and `RedisJobStore`.
- **Multi-node notes:** Multi-node `JdbcJobStore` deployments should keep NTP synchronized across nodes (lease timestamps use UTC JVM `Instant.now()` for dialect/timezone safety). Existing Redis rows created prior to per-job `job-pending`/`job-active` indexing are not backfilled automatically.

## [0.7.0] - 2026-11-16

### Added
- **Atomic Execution Completion & Follow-up:** Added `JobStore.completeExecution(id, status, error, workerId, nextExecution)` SPI method to atomically apply terminal transitions and persist follow-up runs or retries in a single transaction across Memory, JDBC, and Redis.
- **Initial Execution Seeding:** Added `JobStore.seedInitialExecution(execution)` to guarantee idempotent, race-free initial scheduling across cluster restarts and concurrent node startups.
- **Pre-Request Lease Budgeting & Watchdog:** Added monotonic elapsed-time and wall-clock dual deadline budgeting (`newLeaseDeadline`), cancelling execution handlers promptly if a heartbeat hangs or storage latency exceeds the lease duration.
- **Dynamic Store Binding:** Bound active executions to their claiming `JobStore` instance throughout lifecycle transitions (heartbeat, completion, retries, and shutdown release), allowing runtime changes to `KhronaConfig.store` without corrupting in-flight claims.
- **Bounded Concurrency:** Added `KhronaConfig.maxConcurrentExecutions` (default `100`) to bound local active coroutines and avoid thread/memory exhaustion under burst conditions.
- **Query-Side Polling Filtering:** Added `JobStore.listEligibleExecutions(now, limit, jobIds)` and `JdbcDialect.listEligibleExecutionsSql(jobIdCount)` to filter candidates by locally registered handlers directly in SQL, preventing head-of-line blocking from foreign jobs or held `FORBID` locks. Legacy custom dialects without parameter placeholders automatically use progressive query expansion.
- **MySQL `DATETIME(6)` Migration:** Upgraded `khrona_jobs` and `khrona_executions` timestamp columns in MySQL to `DATETIME(6)` to eliminate the Year-2038 limitation and support sub-second precision.
- **Explicit UTC JDBC Timezone Handling:** Explicitly bound and parsed all JDBC timestamps using a UTC `Calendar`, ensuring identical instant interpretation across nodes regardless of JVM default timezones.

### Fixed
- Fixed duplicate interval execution chains being created upon scheduler restarts by anchoring triggers to persisted execution history.
- Fixed `once()` and `at()` one-time triggers unexpectedly re-running after retention cleanup by persisting a durable `_seededExecutionId` marker on the job definition.
- Fixed `FIRE_NOW` cron misfire catch-up storms where an extended outage replayed every missed occurrence back-to-back; executions now clamp the next scheduled run to `now`.
- Fixed handlers throwing fatal `Error` types (e.g. `TODO()`, `AssertionError`) getting permanently stuck in `RUNNING` status; failures are now caught at `Throwable`, increment the attempt counter, and dead-letter properly.
- Fixed silent write loss when `JdbcJobStore` runs on connection pools configured with `autoCommit = false` by explicitly committing write statements.
- Fixed unparseable execution rows with corrupt `payload_json` crashing the entire scheduler polling loop; corrupt records are now isolated and quarantined to `DEAD_LETTERED`.
- Fixed `Scheduler.stop()` exceeding `shutdownTimeout` when handlers block indefinitely by enforcing strict cooperative and hard cancellation deadlines.
- Fixed `Application.scheduler { ... }` in `khrona-ktor` silently ignoring configuration parameters and failing to run validation checks.

## [0.6.0] - 2026-11-13

### Added
- **Multi-Node Retention Cleanup Hardening:** Added `RetentionPolicy.cleanupJitter` (default `0.1`, i.e., 10% startup and per-interval jitter), `FOR UPDATE SKIP LOCKED` support for PostgreSQL, MySQL, and Oracle retention cleanup in `khrona-store-jdbc`, and a distributed Redis cleanup lock (`$namespace:cleanup:lock` via `SET NX PX`) in `khrona-store-redis`.
- **Redis Store Production Hardening:** Added `RedisJobStoreConfig.clusterNamespace(namespace)` for single-slot hash-tagged namespaces (`{...}`), `KhronaRedisOomException` for explicit Redis OOM error mapping, and atomic single-round-trip Lua scripts for `saveExecution`, `listEligibleExecutions`, `isLockHeld`, and batched `cleanupCompletedExecutions` with automatic orphan and stale index self-healing.
- **Quality & Release Gates:** Added Dockerized Ktor CLI generator E2E tests (`:khrona-ktor:e2eTest` across Memory, PostgreSQL, and Redis), active-load and 15-node cluster drain benchmarks (`perfTest`), and CI gates for JaCoCo coverage and Pitest mutation coverage (`>= 90%`).

### Changed
- **Redis Store Production Graduation:** `khrona-store-redis` (`RedisJobStore`) has graduated from experimental to production-ready, backed by atomic single-round-trip Lua scripts, fenced heartbeats and status transitions, automatic orphan/stale index self-healing, distributed retention cleanup locking, `KhronaRedisOomException`, and 15-node cluster benchmarks.
- **Breaking — custom JobStore implementations:** `heartbeat(id: UUID, leaseDuration: Duration)` is replaced by `heartbeat(id: UUID, workerId: String, leaseDuration: Duration): Boolean`, and `updateExecutionStatus(id: UUID, status: ExecutionStatus, error: String?)` is replaced by `updateExecutionStatus(id: UUID, status: ExecutionStatus, error: String? = null, workerId: String? = null): Boolean`. Implementations and direct callers must update and recompile. Renew or transition only when the execution is `CLAIMED`/`RUNNING` and the stored owner matches `workerId` (plus an unexpired lease for `heartbeat`); validate and update atomically. See the [migration notes](README.md#upgrading-to-060).
- **Breaking — custom JdbcDialect implementations:** `JdbcJobStore.heartbeat` now binds four positional `?` parameters (`new expires_at`, `id`, `claimed_by`, `now`) instead of two. Custom `JdbcDialect.heartbeatSql()` implementations must update their SQL placeholders to avoid runtime parameter-binding errors.
- **Breaking — expired lease behavior:** A late heartbeat now returns `false` even if no other worker has reclaimed the execution. Previously it could revive an expired active lease. On a `false` response, the scheduler requests cooperative cancellation of the handler. GC pauses, slow storage, or outages that exhaust the renewal margin can therefore cancel otherwise healthy work. `heartbeatInterval` still defaults to half of `executionLeaseDuration`; size the lease for expected pauses and storage latency.
- Redis heartbeat renewal also requires the corresponding claimed/running sorted-set entry with an unexpired score (checked against both the caller timestamp and Redis server `TIME` at script execution). Missing lease-index entries cause renewal to fail without rebuilding the index.

### Fixed
- Redis heartbeat status validation, lease renewal, index update, and claim-key TTL renewal now execute in one Lua script, preventing a stale heartbeat from restoring a superseded execution or reviving a lease after an in-flight delay past expiry.
- Redis `updateExecutionStatus` now preserves the current sorted-set lease score and claim-lock TTL inside the Lua script instead of overwriting them with a pre-read client snapshot, preventing `CLAIMED` → `RUNNING` transitions from clobbering concurrent heartbeat renewals.
- Redis `resetExpiredExecutions` now resets each expired execution via an atomic Lua script that verifies active status and expired sorted-set score before resetting, preventing stale recovery from clobbering a concurrent reclaim.
- Memory, JDBC, and Redis heartbeats and status transitions (`RUNNING`, `SUCCESS`, `FAILED`, `DEAD_LETTERED`, `MISFIRED`, `PENDING`) now validate per-claim ownership (`<workerId>:<claimId>`), preventing stale claims from overwriting reclaimed/superseded state or scheduling duplicate retries and next recurring runs.
- `Scheduler.pollAndExecute()` and `stop()` now track claims immediately upon `claimExecution` with per-claim tokens and release any claimed-before-launched execution back to `PENDING` if shutdown interrupts post-claim setup.
- `saveExecution` across `MemoryJobStore`, `JdbcJobStore` (PostgreSQL, MySQL, Oracle, H2), and `RedisJobStore` no longer overwrites an already claimed, running, or completed execution when a competing node saves a delayed deterministic `PENDING` execution.

## [0.5.1] - 2026-10-01

### Added
- **Execution Retention & Cleanup:** Added automatic bounded execution retention and cleanup across core scheduler and all storage backends (JDBC, Memory, Redis) with configurable `retention { ... }` DSL block and `idx_khrona_executions_status_completed` index.
- **Kotlin Duration DSL Support:** Supported `kotlin.time.Duration` throughout the DSL (`RetentionPolicy`, `JobBuilder.timeout`, `RetryPolicyBuilder`, `IntervalTrigger`) with full backward compatibility for `java.time.Duration`.

### Changed
- **Documentation & Quick Start:** Streamlined README installation and added complete, runnable copy-paste snippets for both Ktor and Standalone Kotlin applications.
- **Architecture Diagrams:** Updated component and sequence/flowchart diagrams in `README.md` and `.specs/codebase/ARCHITECTURE.md` to reflect the retention and cleanup lifecycle.

## [0.5.0] - 2026-06-16

### Added
- **GitHub Releases:** Added JReleaser-based GitHub release creation with generated release notes and no attached JAR assets.
- **Release Backfill Tooling:** Added a dry-run-first helper for backfilling historical GitHub releases from existing tags.
- **Release Process Notes:** Documented the normal release flow, historical backfill process, and verification commands in `docs/release-process.md`.
- **Flyway Setup Docs:** Added README guidance for using the built-in JDBC schema with Flyway-managed migrations.

### Changed
- Reorganized README getting-started and architecture sections for clearer onboarding.
- Serialized JDBC tests to reduce contention in integration test runs.

### Fixed
- Prevented duplicate schedules when concurrent schedulers handle ignored misfires.

## [0.4.0] - 2026-05-15

### Added
- **Redis Store (Experimental):** New `khrona-store-redis` module providing high-performance, low-latency job storage and distributed coordination.
- **Docker Helper Scripts:** Added `docker-start.sh` and `docker-stop.sh` for easy management of the local Redis development environment.
- **Performance Benchmarks:** Conducted and documented polling performance across all storage engines (PostgreSQL, MySQL, Redis, H2). See `POLLING_PERFORMANCE.md`.

### Changed
- Updated documentation to reflect the Redis Store is ready for use but marked as experimental for production workloads.
- Simplified local development setup instructions in `README.md`.

## [0.3.3] - 2026-05-14

### Fixed
- **Atomic REPLACE:** Improved reliability of job replacement in distributed environments by ensuring claim-before-supersede ordering.
- **Timeouts:** Enhanced enforcement of execution timeouts.

## [0.3.2] - 2026-05-13

### Changed
- **Production Hardening:** Completed major reliability updates including JDBC dispatcher isolation, graceful shutdown, and bounded polling.

## [0.3.1] - 2026-05-10

### Fixed
- **Handler Registry:** Fixed a critical issue where `JobDefinition.handler` could be lost in certain JDBC configurations.
- **Resilient Schedules:** Improved recurring schedule resilience after terminal execution failures.

## [0.3.0] - 2026-05-01

### Added
- **Distributed Coordination:** Introduced multi-node claiming via a lease model and distributed locking with the `FORBID` policy.

## [0.2.0] - 2026-04-15

### Added
- **Persistence:** Introduced JDBC / Postgres storage support.
- **Reliability:** Added one-time jobs, transactional enqueue, retry policies, and dead-letter support.

## [0.1.0] - 2026-04-01

### Added
- **Core Engine:** Initial release with coroutine-native runtime, Kotlin DSL, and Ktor integration.
- **In-Memory Store:** Basic `MemoryJobStore` for single-instance use.
