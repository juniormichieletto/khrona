package io.khrona.core

import kotlinx.coroutines.CancellationException
import java.time.Duration
import java.time.Instant
import java.util.UUID

/**
 * Storage and distributed-coordination SPI backing [Scheduler].
 *
 * ### Ownership & Fencing Contract
 * - Every claimed execution is owned by an opaque `workerId` token (`<schedulerWorkerId>:<claimId>`)
 *   for a bounded lease window (`expiresAt = now + leaseDuration`).
 * - [claimExecution] atomically claims `PENDING` or lease-expired (`expiresAt <= now`) `CLAIMED`/`RUNNING`
 *   executions only when any persisted [JobDefinition] for `jobId` has `paused == false && tombstoned == false`.
 * - [heartbeat] atomically extends an active (`CLAIMED`/`RUNNING`) execution **only** while `workerId`
 *   matches and the lease is strictly unexpired (`expiresAt > now`). Expired leases must never be revived.
 * - [updateExecutionStatus] and [completeExecution] enforce active ownership matching when `workerId != null`,
 *   clear claim metadata (`workerId`, `startedAt`, `expiresAt`) when releasing back to `PENDING`, and record
 *   `completedAt` on terminal transitions.
 *
 * ### Payload & Atomicity Contract
 * - Execution payloads must conform to [PayloadCodec] across all implementations (`MemoryJobStore`,
 *   `JdbcJobStore`, `RedisJobStore`), failing fast with [IllegalArgumentException] on unsupported values.
 * - Default interface implementations on [registerJobDefinition], [seedInitialExecution], [completeExecution],
 *   [replayDeadLetterExecution], [cancelPendingExecutions], [countExecutions], and filtered
 *   [listEligibleExecutions] are sequential fallbacks for minimal custom/test stores; distributed production
 *   stores must override them atomically and satisfy `io.khrona.core.testing.JobStoreContract`.
 * - All methods must rethrow [CancellationException] unmodified.
 */
interface JobStore {
    suspend fun saveJob(job: JobDefinition)

    /**
     * Persists or updates a registered [JobDefinition] while atomically preserving persisted
     * operator-control flags (`paused`, `tombstoned`, `tombstonedAt`) already stored for [job.id].
     *
     * Built-in stores (`MemoryJobStore`, `JdbcJobStore`, `RedisJobStore`) execute the read-merge-write
     * atomically without clearing initial seed tracking markers. Returns the merged definition.
     */
    suspend fun registerJobDefinition(job: JobDefinition): JobDefinition {
        val effective = mergeRegisteredJobDefinition(getJob(job.id), job)
        saveJob(effective)
        return effective
    }

    suspend fun getJob(jobId: String): JobDefinition?
    suspend fun listJobs(): List<JobDefinition>

    /**
     * Persists or updates [execution].
     *
     * If an execution with [execution.id] already exists in a non-`PENDING` state and
     * `execution.status == ExecutionStatus.PENDING`, the store must preserve the existing state
     * without overwriting it. Validates and normalizes `execution.payload` via [PayloadCodec].
     */
    suspend fun saveExecution(execution: JobExecution)

    /**
     * Atomically persists [execution] only if no execution with [execution.id] already exists.
     *
     * Unlike [saveExecution], this must not overwrite an existing `PENDING` execution either.
     * Built-in stores (`MemoryJobStore`, `JdbcJobStore`, `RedisJobStore`) implement this atomically.
     * Returns `true` if [execution] was inserted, or `false` if an execution with the same ID already exists.
     */
    suspend fun saveExecutionIfAbsent(execution: JobExecution): Boolean {
        if (getExecution(execution.id) != null) return false
        saveExecution(execution)
        return true
    }

    /**
     * Seeds the initial scheduled execution for a job only if no execution with
     * [execution.id] already exists, no non-terminal (`PENDING`, `CLAIMED`, or `RUNNING`)
     * execution currently exists for [execution.jobId], and any persisted [JobDefinition] for
     * [execution.jobId] is not `tombstoned`.
     *
     * Built-in stores (`MemoryJobStore`, `JdbcJobStore`, `RedisJobStore`) execute this check
     * and persist a durable seed marker atomically. The default implementation is a non-atomic
     * fallback for minimal custom/test stores; production custom stores must override this method.
     *
     * Returns `true` if [execution] was persisted, or `false` if seeding was skipped.
     */
    suspend fun seedInitialExecution(execution: JobExecution): Boolean {
        if (getJob(execution.jobId)?.tombstoned == true) return false
        if (getExecution(execution.id) != null) return false
        saveExecution(execution)
        return true
    }

    /**
     * Updates the status of execution [id] to [status].
     *
     * When [workerId] is non-null, the store must atomically verify that the execution is currently
     * in an active (`CLAIMED` or `RUNNING`) state and owned by [workerId] before applying the transition.
     * When transitioning to `PENDING` (releasing a claim), the store clears `workerId`, `startedAt`, and `expiresAt`.
     * Returns `true` if the execution was updated, or `false` if the execution does not exist or ownership/state validation failed.
     */
    suspend fun updateExecutionStatus(
        id: UUID,
        status: ExecutionStatus,
        error: String? = null,
        workerId: String? = null
    ): Boolean

    /**
     * Updates the status of execution [id] to [status] and persists [nextExecution]
     * (such as a recurring follow-up or retry execution) when non-null, not already present,
     * and the target job for [nextExecution.jobId] is not `tombstoned`.
     *
     * When [workerId] is non-null, the store verifies that [id] is currently in an active
     * (`CLAIMED` or `RUNNING`) state and owned by [workerId] before applying the transition or
     * persisting [nextExecution].
     *
     * If the job for [nextExecution.jobId] is persisted with `tombstoned == true`, [id] still
     * transitions to [status] and this method returns `true`, while [nextExecution] is suppressed
     * atomically inside the same store transaction.
     *
     * Built-in stores (`MemoryJobStore`, `JdbcJobStore`, `RedisJobStore`) execute both steps
     * atomically. The default implementation is a sequential fallback for custom/test stores
     * that updates the status of [id] first (enforcing [workerId] ownership) and only saves
     * [nextExecution] if the status transition succeeded and the job is not tombstoned; production
     * custom stores must override this method inside a single store transaction.
     */
    suspend fun completeExecution(
        id: UUID,
        status: ExecutionStatus,
        error: String? = null,
        workerId: String? = null,
        nextExecution: JobExecution? = null
    ): Boolean {
        if (!updateExecutionStatus(id, status, error, workerId)) return false
        if (nextExecution != null && getJob(nextExecution.jobId)?.tombstoned != true && getExecution(nextExecution.id) == null) {
            saveExecution(nextExecution)
        }
        return true
    }

    suspend fun getExecution(id: UUID): JobExecution?

    suspend fun listExecutions(query: JobExecutionQuery = JobExecutionQuery()): List<JobExecution>

    suspend fun countExecutions(query: JobExecutionQuery = JobExecutionQuery()): Long =
        listExecutions(query.copy(limit = Int.MAX_VALUE)).size.toLong()

    suspend fun checkHealth(): StoreHealth {
        val startNanos = System.nanoTime()
        return try {
            listJobs()
            StoreHealth(
                status = HealthStatus.UP,
                latency = Duration.ofNanos((System.nanoTime() - startNanos).coerceAtLeast(0L))
            )
        } catch (ce: CancellationException) {
            throw ce
        } catch (e: Exception) {
            StoreHealth(
                status = HealthStatus.DOWN,
                latency = Duration.ofNanos((System.nanoTime() - startNanos).coerceAtLeast(0L)),
                errorType = ErrorDiagnosticFormatter.typeName(e),
                detail = e.message
            )
        }
    }

    suspend fun listEligibleExecutions(now: Instant, limit: Int = Int.MAX_VALUE): List<JobExecution>

    suspend fun listEligibleExecutions(
        now: Instant,
        limit: Int = Int.MAX_VALUE,
        jobIds: Set<String>?
    ): List<JobExecution> {
        if (limit <= 0) return emptyList()
        val eligible = listEligibleExecutions(now, if (jobIds == null) limit else Int.MAX_VALUE)
        if (jobIds == null) return eligible.take(limit)
        if (jobIds.isEmpty()) return emptyList()
        return eligible.asSequence().filter { it.jobId in jobIds }.take(limit).toList()
    }

    /**
     * Atomically transitions an eligible (`PENDING`, or expired `CLAIMED`/`RUNNING`) execution [id]
     * to `CLAIMED` for [workerId] with [leaseDuration].
     *
     * When a `JobDefinition` exists for the execution's `jobId` with `paused == true` or
     * `tombstoned == true`, this method must atomically refuse the claim and return `false` without
     * mutating the execution. If no `JobDefinition` is persisted for the execution's `jobId`,
     * claiming proceeds normally.
     *
     * Built-in stores (`MemoryJobStore`, `JdbcJobStore`, `RedisJobStore`) serialize this check
     * atomically with [saveJob]; production custom stores must enforce the same guarantee.
     */
    suspend fun claimExecution(id: UUID, workerId: String, leaseDuration: java.time.Duration): Boolean
    
    /**
     * Atomically renews an unexpired CLAIMED/RUNNING execution owned by [workerId].
     * Returns false without changing the execution when ownership or lease validation fails,
     * including when the lease expired before any worker reclaimed it.
     * The scheduler requests cooperative cancellation when renewal returns false.
     */
    suspend fun heartbeat(id: UUID, workerId: String, leaseDuration: java.time.Duration): Boolean
    suspend fun isLockHeld(lockKey: String, excludeExecutionId: UUID? = null): Boolean
    suspend fun resetExpiredExecutions(now: Instant): Int

    /**
     * Marks all RUNNING/CLAIMED executions for a specific lock key as SUPERSEDED.
     * Returns the list of UUIDs that were superseded.
     */
    suspend fun supersedeExecutionsByLockKey(lockKey: String, excludeExecutionId: UUID? = null): List<UUID>

    /**
     * Purges terminal executions completed before [before] matching [statuses], up to [limit] rows.
     * Returns the number of deleted executions.
     */
    suspend fun cleanupCompletedExecutions(
        before: Instant,
        statuses: Set<ExecutionStatus> = setOf(
            ExecutionStatus.SUCCESS,
            ExecutionStatus.FAILED,
            ExecutionStatus.MISFIRED,
            ExecutionStatus.SUPERSEDED,
            ExecutionStatus.CANCELLED
        ),
        limit: Int = 1000
    ): Int

    /**
     * Atomically transitions a `DEAD_LETTERED` execution [deadLetterId] to `REPLAYED` (updating its
     * error diagnostic when [auditError] is non-null) and persists a new `PENDING` [replayExecution]
     * for the same `jobId`.
     *
     * Rejects replay and returns `false` without mutating either record if [deadLetterId] does not
     * exist, is no longer `DEAD_LETTERED`, does not match [replayExecution.jobId], if
     * [replayExecution.id] already exists, or if the job definition exists with `tombstoned == true`.
     *
     * Built-in stores (`MemoryJobStore`, `JdbcJobStore`, `RedisJobStore`) execute both updates
     * atomically. The default implementation is a sequential fallback for custom/test stores;
     * production custom stores must override this method inside a single store transaction.
     */
    suspend fun replayDeadLetterExecution(
        deadLetterId: UUID,
        replayExecution: JobExecution,
        auditError: String? = null
    ): Boolean {
        require(replayExecution.status == ExecutionStatus.PENDING) { "replayExecution must have PENDING status" }
        val existing = getExecution(deadLetterId) ?: return false
        if (existing.status != ExecutionStatus.DEAD_LETTERED) return false
        if (existing.jobId != replayExecution.jobId) return false
        if (getJob(existing.jobId)?.tombstoned == true) return false
        if (getExecution(replayExecution.id) != null) return false
        if (!updateExecutionStatus(deadLetterId, ExecutionStatus.REPLAYED, error = auditError ?: existing.error, workerId = null)) {
            return false
        }
        saveExecution(replayExecution)
        return true
    }

    /**
     * Transitions all `PENDING` executions for [jobId] to `CANCELLED`, updating `error` when [error]
     * is non-null, and returns the IDs of the cancelled executions.
     */
    suspend fun cancelPendingExecutions(
        jobId: String,
        error: String? = null
    ): List<UUID> {
        val pending = listExecutions(
            JobExecutionQuery(
                jobId = jobId,
                statuses = setOf(ExecutionStatus.PENDING),
                limit = Int.MAX_VALUE
            )
        )
        val cancelledIds = mutableListOf<UUID>()
        for (execution in pending) {
            if (updateExecutionStatus(execution.id, ExecutionStatus.CANCELLED, error = error ?: execution.error, workerId = null)) {
                cancelledIds.add(execution.id)
            }
        }
        return cancelledIds
    }

    /**
     * Permanently deletes the persisted [JobDefinition] (and any seed tracking marker) for [jobId].
     * Returns `true` if a job definition was deleted, or `false` if no job with [jobId] existed.
     */
    suspend fun deleteJob(jobId: String): Boolean =
        throw UnsupportedOperationException("deleteJob is not implemented by ${this::class.simpleName}")

    companion object {
        fun mergeRegisteredJobDefinition(
            existing: JobDefinition?,
            incoming: JobDefinition
        ): JobDefinition {
            if (existing == null) return incoming
            val effectivePaused = existing.paused || incoming.paused
            val effectiveTombstoned = existing.tombstoned || incoming.tombstoned
            val effectiveTombstonedAt = when {
                existing.tombstoned -> existing.tombstonedAt ?: incoming.tombstonedAt
                incoming.tombstoned -> incoming.tombstonedAt
                else -> null
            }
            return incoming.copy(
                paused = effectivePaused,
                tombstoned = effectiveTombstoned,
                tombstonedAt = effectiveTombstonedAt
            )
        }
    }
}
