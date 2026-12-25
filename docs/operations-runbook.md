# Operations Runbook

This runbook covers day-2 operation of **Khrona** in production: sizing, observability, degraded/unavailable stores, lease recovery, dead-letter handling, graceful shutdown, upgrades, and data retention.

For distributed failure guarantees and edge-case semantics, see [Distributed Guarantees](distributed-guarantees.md). For JDBC schema migrations and rollbacks, see [JDBC Upgrades](upgrades.md).

## 1. Sizing & Configuration Baselines

| Parameter | Default | Guidance |
| --- | --- | --- |
| `pollingInterval` | `1000ms` | Keep short enough for your lag SLO while avoiding unnecessary DB/Redis load. In large fleets, increase or keep near `1s`. |
| `pollBatchSize` | `100` | Tune relative to `maxConcurrentExecutions` and average job duration. |
| `maxConcurrentExecutions` | `100` | Upper bound on active handler coroutines per node. Size to avoid memory/pool exhaustion under bursts. |
| `executionLeaseDuration` | `5m` | Must exceed **worst-case GC pause + storage round-trip latency + maximum tolerated clock skew** with margin. |
| `heartbeatInterval` | `executionLeaseDuration / 2` | Ensures at least one full renewal margin before lease expiry. Do not set too close to `executionLeaseDuration`. |
| `shutdownTimeout` | `25s` | Must be shorter than your orchestrator's `terminationGracePeriodSeconds` (often `30s`) so claims release cleanly before `SIGKILL`. |
| JDBC pool size | host-owned (`DataSource`) | Khrona does **not** bundle HikariCP. Allocate headroom above `maxConcurrentExecutions` if handlers share the same pool. **Always configure driver-level `connectTimeout` and `socketTimeout`** (e.g., PostgreSQL `?connectTimeout=5&socketTimeout=10`) so frozen/blackholed DB peers fail fast instead of blocking indefinitely on `queryTimeout`. |

## 2. Monitoring Lag & Health

Wire `MicrometerKhronaObserver` or `OpenTelemetryKhronaObserver` (from `khrona-observability`) or a custom `KhronaObserver` into `KhronaConfig.observer`.

- **Bounded metric labels:** Execution IDs belong in logs/traces (`MDC` `correlationId`, `ExecutionContext.executionId`), never in metric labels.
- **Health endpoint:** Expose `Scheduler.health()` via your host application's readiness/liveness route.
  - `STOPPED` — scheduler not started or shut down.
  - `STARTING` — scheduler loop launched; initial job registration / first successful poll not yet completed.
  - `UP` — polling and store connectivity healthy.
  - `DEGRADED` — transient poll failures or slow/unhealthy store checks while retrying.
  - `DOWN` — store unavailable or scheduler loop stopped unexpectedly.
- **High scheduler lag:**
  1. Check active concurrency vs `maxConcurrentExecutions` (saturating workers queues eligible rows).
  2. Check store latency (slow `listEligibleExecutions` / `claimExecution` or missing indexes).
  3. Scale out additional worker nodes horizontally (all nodes share the same store safely via lease fencing).

## 3. Unavailable Stores & Recovery

- On startup, if the store is unreachable, `Scheduler` keeps retrying job registration and seeding until the store comes back.
- During runtime outages:
  - Polling catches store exceptions, records health degradation (`DEGRADED`/`DOWN`), and retries on the next poll cycle.
  - In-flight executions keep a dual deadline watchdog (monotonic elapsed + wall-clock `expiresAt`). If heartbeats cannot reach the store before lease expiry, Khrona cooperatively cancels the handler to reduce duplicate side effects.
- Once the store recovers:
  - Polling automatically resumes and transitions health back to `UP`.
  - Expired `CLAIMED`/`RUNNING` rows are reset to `PENDING` by `resetExpiredExecutions(now)`.

## 4. Stale Lease Recovery & Process Crashes

- Every `> 1 minute`, the scheduler calls `store.resetExpiredExecutions(now)` to reclaim leases whose `expiresAt` has passed.
- **Caught `Throwable` vs OS kill (`SIGKILL` / OOM):**
  - Caught failures (including `Error`) increment `attempt`, schedule retries with backoff, and transition to `DEAD_LETTERED` once `maxAttempts` is reached.
  - Uncaught process crashes (`SIGKILL`, host power loss) cannot run `catch` blocks; `resetExpiredExecutions(now)` resets the row to `PENDING` **without incrementing `attempt`**.
- **If a job causes repeated OOM/crash loops:**
  1. Pause the job immediately via `scheduler.pauseJob(jobId)` (persisted across all nodes).
  2. Investigate heap/native memory or external dependency limits using `correlationId` / `executionId`.
  3. Cancel or fix the offending payload before calling `scheduler.resumeJob(jobId)`.

## 5. Dead-Letter Queue (DLQ) Handling

Use the `Scheduler` operator APIs (exposing them behind your host app's authenticated admin routes):

1. **Inspect:** `listDeadLetters(...)`, `countDeadLetters(...)`, `getDeadLetter(id)` — check `error`, `attempt`, `scheduledAt`, and `payload`.
2. **Fix root cause** (code bug, downstream outage, or bad payload/config) before replaying.
3. **Replay:** `replayDeadLetter(id)` or `replayDeadLetters(...)` — atomically marks the original row `REPLAYED` (audit trail) and enqueues a new `PENDING` execution with a new execution ID.
4. **Preventing sensitive leaks:** Configure custom error redaction on `ErrorDiagnosticFormatter` if exception messages may contain secrets or PII.

## 6. Graceful Shutdown

1. Stop admitting new traffic / trigger `scheduler.stop()` on `SIGTERM`.
2. `Scheduler.stop()` stops polling, requests cooperative cancellation on active handlers, waits up to `shutdownTimeout`, and releases still-owned `CLAIMED`/`RUNNING` executions back to `PENDING` using owner-fenced updates.
3. Ensure blocking I/O inside handlers runs on `Dispatchers.IO` or a dedicated dispatcher and checks coroutine cancellation / timeouts; cancellation cannot forcibly terminate arbitrary uninterruptible blocking calls.
4. If shutdown is killed forcefully (`SIGKILL`), surviving peers recover abandoned leases via `resetExpiredExecutions(now)`.

## 7. Upgrades & Rollbacks

- Follow the stop-and-upgrade sequence in [JDBC Upgrades](upgrades.md):
  1. Back up the database (including `khrona_jobs`, `khrona_executions`, `khrona_schema_history`, and DB time-zone settings).
  2. Stop/drain workers.
  3. Start one upgraded instance to run `JdbcJobStore.migrate()` and verify schema history.
  4. Start remaining nodes and monitor claims, expired leases, and health.
- **No automatic down migrations:** To roll back an incompatible schema change, restore the pre-upgrade backup and previous artifacts together, reconciling any post-backup side effects before restarting workers.
- **MemoryStore note (upgrading from `0.7.0`):** `MemoryJobStore` now normalizes payloads via `PayloadCodec` identically to JDBC and Redis (`Int` → `Long`, `Float` → `Double`, unmodifiable collections).

## 8. Data Retention & Cleanup

- Configure `retention { enabled = true; maxAge = ...; cleanupInterval = ...; cleanupJitter = 0.1 }` to bound terminal execution growth.
- Multi-node safety:
  - **PostgreSQL / MySQL / Oracle:** `FOR UPDATE SKIP LOCKED` prevents cleanup contention.
  - **Redis:** Distributed cleanup lock (`$namespace:cleanup:lock` via `SET NX PX`) ensures one cleaner runs at a time.
  - **Jitter:** Default `0.1` (10%) spreads startup and periodic cleanup sweeps across fleet restarts.
- Keep `maxAge` long enough for your DLQ triage, audit, and debugging window. Note that `once()` / `at()` completion markers persist on the job definition so retention cleanup does not re-run completed one-time jobs.
