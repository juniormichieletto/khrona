# Distributed Guarantees & Failure Model

Khrona provides **at-least-once** execution across `MemoryJobStore`, `JdbcJobStore`, and `RedisJobStore`. It intentionally does not claim "exactly-once" execution.

## 1. Delivery Contract & Handler Idempotency

Because a worker can crash, stall, or lose a lease *after* performing an external side effect and *before* committing completion to the store, handlers **must be idempotent**.

- Use `ExecutionContext.executionId` as an idempotency key for a single execution record (stable across **lease reclaims** of the same row).
- Across **retries** triggered by caught exceptions, Khrona persists a new `JobExecution` row with a **new `executionId`** and increments `attempt`, while preserving `correlationId` across the retry chain.
- Manual `trigger()` and `replayDeadLetter()` create a new `executionId`.
- If you need idempotency across retries as well as lease reclaims, pass a domain idempotency key in the payload or key off `correlationId`.

## 2. Ownership Fencing & Stale-Owner Rejection

Every claim generates a unique opaque owner token (`<workerId>:<claimId>`).

- `heartbeat(id, workerId, leaseDuration)` succeeds **only** when the execution is `CLAIMED`/`RUNNING`, the owner token matches, **and** the lease has not expired.
- `updateExecutionStatus` and `completeExecution` validate the same owner token atomically.
- A delayed worker whose lease was expired or reclaimed by another peer is rejected (`false`), preventing split-brain completion, duplicate retry scheduling, or duplicate follow-up runs.
- In `RedisJobStore`, status transitions, heartbeat renewal, and stale-execution reset execute as single-round-trip Lua scripts validated against both the caller timestamp and Redis server `TIME`.

## 3. Lease Clock-Skew Policy

- **Recommended skew bound:** Keep host clocks synchronized with NTP/chrony within **≤ 1–2 seconds** across all scheduler nodes.
- **Lease sizing rule:** Size `executionLeaseDuration` so that:
  - `executionLeaseDuration - heartbeatInterval > maxClockSkew + maxGcPause + maxStorageLatency`
- **Dual local watchdog:** Each active execution maintains both a wall-clock deadline (`expiresAt`) and a monotonic elapsed-time deadline (`System.nanoTime()`), protecting against backward/forward local clock jumps during a single execution's heartbeat cycle.
- **Store-time authority:**
  - `RedisJobStore` validates heartbeat lease expiry against Redis server `TIME` inside Lua.
  - `JdbcJobStore` binds and reads all timestamps using explicit UTC `Calendar` instances (and MySQL V1 converts legacy `TIMESTAMP` columns to `DATETIME(6)` in UTC session mode).
  - `MemoryJobStore` is single-process and uses the configured `Clock`.

## 4. Process-Crash Recovery Accounting

- Caught exceptions and `Error` types (including `TODO()` / `AssertionError`) are caught at `Throwable`, increment `attempt`, schedule retries according to `RetryPolicy`, and dead-letter when `maxAttempts` is reached.
- **OS-killed JVMs (`SIGKILL`, OOM killer, node panic):**
  - No `catch` or shutdown hook can run.
  - Once `expiresAt` passes, `resetExpiredExecutions(now)` resets the row from `CLAIMED`/`RUNNING` back to `PENDING` and clears `workerId`, `startedAt`, and `expiresAt`.
  - **`attempt` is intentionally NOT incremented** by `resetExpiredExecutions(now)` across `MemoryJobStore`, `JdbcJobStore`, and `RedisJobStore`.
  - Consequence: a deterministic crash-loop (e.g., an execution that reliably triggers OOM) can be reclaimed repeatedly until an operator pauses the job (`scheduler.pauseJob(jobId)`), inspects the execution, and fixes the root cause.

## 5. Blocking-Handler Isolation & Cooperative Cancellation

- Khrona executes handlers inside coroutines on the `Scheduler`'s configured `CoroutineScope` (default: `Dispatchers.Default + SupervisorJob()`).
- Cooperative cancellation is triggered on:
  - `ExecutionContext.timeout` expiry
  - Failed/expired heartbeat renewal
  - `Scheduler.stop()` / `stopExecution()`
- **Limits:**
  - Calling blocking JDBC, HTTP, or file I/O directly on `Dispatchers.Default` can starve scheduler polling and heartbeats for sibling jobs on the same node. Wrap blocking calls in `withContext(Dispatchers.IO)` or a dedicated bounded dispatcher.
  - Kotlin coroutine cancellation cannot forcibly terminate non-interruptible blocking syscalls or infinite loops that ignore cancellation. Handlers doing long work should call `ensureActive()` / `ExecutionContext.checkpoint()` periodically.

## 6. Topology & Failover Boundaries

- **PostgreSQL / MySQL / Oracle:** Supported multi-node production backends. Failover and partition behavior depend on the database's configured consistency/replication mode; ensure writers connect only to the primary.
- **Redis (`RedisJobStore`):** Supported on **standalone Redis** or a **single-slot proxy**. `RedisJobStoreConfig.clusterNamespace(namespace)` applies `{...}` hash tags for same-slot Lua execution, but full Redis Cluster routing/failover (multi-shard MOVED/ASK handling across node restarts) is **not** part of the current supported matrix.
- **Memory (`MemoryJobStore`):** Single-process only (no cross-node coordination or crash persistence).
