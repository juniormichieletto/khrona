# ROADMAP — Khrona

## 1.0 Readiness Acceptance

Detailed deliverables, acceptance evidence, and Dockerized Ktor generator coverage are tracked in [the 1.0 readiness notes](../../docs/1.0-readiness.md).

- [x] API-1: Stable handler/store API and SPI, execution context, compatibility checks, and deprecation policy (`.specs/features/api-1-stable-api-and-spi/`, `docs/api-and-compatibility.md`).
- [x] OBS-1: Metrics, tracing/integration hooks, scheduler/store health, and failure diagnostics (`.specs/features/observability-and-health/`).
- [x] OPS-1: Queries, pause/resume, supported cancellation, DLQ inspection/replay, and job reconciliation (`.specs/features/ops-dlq-and-reconciliation/`). Manual triggering already exists.
- [ ] UPG-1: Versioned migrations, populated-data upgrades, and rollback/recovery procedures.
- [ ] DIST-1: Clock-skew/crash-recovery policy, partitions/failover evidence, soak tests, and blocking/cancellation limits.
- [ ] REL-1: Test-gated publishing, scanning/security reporting, deployment support matrix, and operations runbook.

The current generated-app E2E baseline covers Memory, PostgreSQL, and Redis via `./gradlew :khrona-ktor:e2eTest`. Extend it as consumer-facing capabilities land, alongside focused contract, upgrade, and failure tests. `v0.7.0` shipped Production Readiness Hardening; Android SQLite is allocated to `v0.8` below.

## Next Tasks
- [x] Run Redis v0.4 release-readiness review
- [x] Implement Core Job Management API (v0.5)
- [x] Implement Metrics (Micrometer/OpenTelemetry) (v0.5)
- [ ] Add lock inspection capabilities (v0.5)
- [ ] Implement Android SQLite Store (v0.8)

## v0.1: Core & In-Memory
- [x] Project Setup & Module Structure
- [x] Core Domain Models (JobDefinition, JobExecution, etc.)
- [x] Kotlin DSL for Job Definition
- [x] In-Memory Job Store (`MemoryJobStore`)
- [x] Basic Scheduler Runtime (Coroutine-native)
- [x] Interval & Cron Triggers (In-Memory)
- [x] Startup Trigger Support (Basic implementation via initial scheduling)
- [x] Ktor Plugin Integration (Lifecycle)

## v0.2: Persistence & Reliability
- [x] JDBC / Postgres Persistence
- [x] One-time Jobs (Persistent)
- [x] Transactional Enqueue
- [x] Retry Policies & Backoff
- [x] Dead-Letter Support

## v0.3: Distributed & Coordination
- [x] Multi-node Claiming (Lease Model)
- [x] Distributed Locking (`FORBID` policy)
- [x] Stale Worker Recovery

## v0.3.1: Reliability Hardening
- [x] Fix JDBC Handler Registry (JobDefinition.handler loss)
- [x] Resilient Recurring Schedules (Next run after terminal failure)
- [x] Execution Timeouts Enforcement
- [x] Observable API (Suspendable register/trigger)
- [x] Structured JSON Payloads
- [x] JDBC Schema Optimization (Indexing)
- [x] Fail-fast JDBC Migration
- [x] Safe REPLACE Ordering (claim before supersede)

## v0.3.2: Production Readiness Hardening
- Implementation plan: `.specs/features/v0.3.2-production-readiness/`
- [x] Fix Ktor quick-start/API mismatch so documented setup compiles as written
- [x] Isolate blocking JDBC operations from coroutine scheduler/application dispatchers
- [x] Add graceful scheduler shutdown with bounded wait for active executions
- [x] Mark or release owned `CLAIMED`/`RUNNING` executions during shutdown instead of relying only on lease expiry
- [x] Make execution lease duration configurable
- [x] Make heartbeat interval configurable or derive it from validated lease settings
- [x] Add bounded polling/claiming so large backlogs do not load every eligible execution each poll
- [x] Validate retry policy inputs (`maxAttempts`, delays, factor, jitter)
- [x] Fix fractional retry backoff factor handling
- [x] Fail fast or require explicit serialization for unsupported JDBC payload types (no silent fallback)
- [x] Hardened pollBatchSize validation
- [x] Completed JDBC dispatcher isolation (including lazy dialect resolution and suspend migrate)

## v0.4: Redis Store
- Implementation plan: `.specs/features/v0.4-redis-store/`
- Status: Fully implemented. **Production-ready (graduated in v0.6.0).**
- [x] Add `khrona-store-redis` module
- [x] Implement Redis-backed `JobStore`
- [x] Add atomic Redis claiming, heartbeat, recovery, and lock semantics
- [x] Add Redis Testcontainers integration coverage
- [x] Document Redis persistence, eviction, namespace, and cleanup tradeoffs

## v0.5: Ops & Visibility
- [x] Execution Retention & Cleanup (v0.5.1)
- [x] Kotlin Duration DSL Support (v0.5.1)
- [x] Misfire Policies (v0.5.0)
- [x] Core Job Management API
- [x] Metrics & Tracing (Micrometer/OpenTelemetry) — `.specs/features/observability-and-health/`
- [ ] Lock Inspection

## v0.6: Hardening
- [x] Breaking heartbeat ownership validation (`workerId`) and expired-lease handling across Memory, JDBC, and Redis (v0.6.0)
- [x] Atomic Redis heartbeat renewal, lease-preserving status transitions, and atomic stale-execution reset (v0.6.0)
- [x] Fence status transitions (`RUNNING`, `SUCCESS`, `FAILED`, `DEAD_LETTERED`, `MISFIRED`, `PENDING`) and next-run scheduling against stale claims (v0.6.0)
- [x] Introduce a per-claim token (`<workerId>:<claimId>`) to distinguish successive claims and harden claimed-before-active shutdown release (v0.6.0)
- [x] Production readiness defect fixes across lifecycle, concurrency, and persistence (v0.7.0)
- [ ] Testkit (Virtual Time)
- [ ] Focused shutdown and cancellation contract tests
- [ ] Documentation & Samples
- [ ] Performance Tuning
- [ ] Establish Performance Test CI Pipeline to prevent regressions
- [ ] Timezone-aware cron scheduling
- [ ] Dead-letter queue tooling enhancements for inspection, replay, and cleanup
- [x] Job pause/disable support
- [ ] Persisted job reconciliation for jobs removed from code
- [ ] Cross-Database Adaptive Delay Scheduler
- [ ] Adaptive scheduler configuration docs

## v0.7: Production Readiness Hardening
- [x] Atomic execution completion and follow-up scheduling (`completeExecution`)
- [x] Idempotent initial execution seeding (`seedInitialExecution`)
- [x] Dual-clock pre-request lease budgeting and hung heartbeat cancellation
- [x] Execution-level dynamic store binding across lifecycle transitions
- [x] Bounded execution concurrency per node (`maxConcurrentExecutions`)
- [x] Query-side candidate filtering to prevent head-of-line blocking
- [x] MySQL `DATETIME(6)` timestamp migration and UTC Calendar JDBC bindings
- [x] Poison row isolation and dead-lettering

## v0.8: Android SQLite Store
- Implementation plan: `.specs/features/v0.7-android-sqlite/`
- [ ] Add `khrona-store-android-sqlite` module
- [ ] Implement Android-compatible SQLite `JobStore`
- [ ] Add versioned schema and migrations
- [ ] Add Android SQLite store contract tests
- [ ] Document Android lifecycle and WorkManager integration boundaries

## Future Considerations
- **Performance CI Pipeline:** Integrate the preserved `@Disabled` performance tests into the CI/CD pipeline (e.g., as a scheduled nightly job) to monitor for significant CPU or memory utilization regressions across all storage engines.
- **Cross-Database Adaptive Delay Scheduler:** Replace fixed idle polling with a hybrid adaptive loop that sleeps until the next known execution, stale recovery deadline, or a configurable max polling interval.
 The baseline must work across Memory, H2, PostgreSQL, MySQL, and Oracle without database-specific notifications. Native database wake-up mechanisms may be added later as optional optimizations.
- **Shutdown contract hardening:** Add focused tests for timeout, shutdown cancellation, cancellation propagation, and the claimed-before-active edge so the documented lifecycle remains enforceable.
- **Timezone support:** Add timezone-aware cron scheduling while preserving UTC as the portable default behavior.
- **Dead-letter queue tooling:** Expand current terminal `DEAD_LETTERED` status into operator-friendly inspection, replay, and cleanup workflows.
- **Job pause/disable:** Allow jobs to be temporarily suppressed without removing their definitions from code or storage.
- **Persisted job reconciliation:** Detect persisted jobs whose code-defined handler is no longer registered, then provide explicit disable, tombstone, cleanup, or migration workflows instead of leaving stale executions to be skipped forever.
- **Android OS wake-up integration:** Android SQLite persists Khrona state, but exact alarms, foreground services, and WorkManager orchestration should remain app-level integration points unless a later Android integration module is justified.
- **Dynamic Worker Sizing:** Automatically adjust the number of concurrent execution coroutines based on load.
