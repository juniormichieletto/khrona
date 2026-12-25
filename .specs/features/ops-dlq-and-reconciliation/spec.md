# OPS-1 Completion: DLQ Replay & Removed-Handler Reconciliation

## Scope

Completes the remaining `OPS-1` acceptance criteria in `docs/1.0-readiness.md`:

1. **Dead-letter inspection & replay:**
   - Core scheduler APIs: `listDeadLetters`, `countDeadLetters`, `getDeadLetter`, `replayDeadLetter`, and `replayDeadLetters`.
   - New terminal status `ExecutionStatus.REPLAYED` (`isTerminal = true`, excluded from default `RetentionPolicy.statuses` so replay audit history stays intact unless explicitly opted in).
   - Atomic `JobStore.replayDeadLetterExecution(deadLetterId, replayExecution, auditError)` across `MemoryJobStore`, `JdbcJobStore` (PostgreSQL, MySQL, Oracle, H2), `RedisJobStore` (`REPLAY_DEAD_LETTER_SCRIPT`), and `MockJobStore`.
   - Replay creates a brand-new `PENDING` execution (`id = UUID.randomUUID()`, `attempt = 0`, preserved `payload` and `correlationId`), transitions the original execution atomically from `DEAD_LETTERED` to `REPLAYED` with structured audit metadata (`replayedAs`, `replayedAt`, optional `actor` & `reason`), logs an `INFO` audit entry, and notifies `KhronaObserver.onExecutionScheduled(..., ScheduleReason.DEAD_LETTER_REPLAY)` and `KhronaObserver.onDeadLetterReplayed(...)`.

2. **Removed-handler reconciliation & tombstoning:**
   - Persisted tombstone flags `JobDefinition.tombstoned: Boolean = false` and `JobDefinition.tombstonedAt: Instant? = null` (schema-compatible with legacy JSON definitions).
   - Core scheduler APIs: `listUnregisteredJobs`, `tombstoneJob`, `restoreJob`, `purgeTombstonedJob`, and `reconcileUnregisteredJobs` (`REPORT_ONLY`, `PAUSE`, `TOMBSTONE`, `PURGE_IF_EMPTY`).
   - Store enforcement: `registerJobDefinition` atomically preserves persisted `paused` / `tombstoned` / `tombstonedAt` flags without clearing seed markers; `claimExecution`, `seedInitialExecution`, and `completeExecution` (`nextExecution`) atomically honor tombstones; `cancelPendingExecutions` cancels pending work (`CANCELLED`); and `deleteJob` removes job definitions + initial seed tracking only once explicitly purged with zero persisted executions.
   - Scheduler enforcement: `start()` / `registerJob()` preserve persisted tombstones and skip seeding; `pollAndExecute()` skips tombstoned jobs without head-of-line starvation; manual `trigger()` / `startJob()` / `pauseJob()` / `resumeJob()` / `replayDeadLetter()` reject tombstoned jobs; mid-run tombstoning stops scheduling follow-up retries or recurring executions when the active run finishes; observer notified via `KhronaObserver.onJobTombstoned`.

3. **E2E consumer workflows:**
   - Extended Dockerized Ktor E2E workflows (`:khrona-ktor:e2eTest`) across Memory, PostgreSQL (`JdbcJobStore`), and Redis (`RedisJobStore`) covering pause/resume/queries/local stop (Redis), DLQ inspection/replay, and removed-handler reconciliation/tombstoning.
