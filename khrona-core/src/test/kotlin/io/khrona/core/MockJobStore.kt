package io.khrona.core

import java.time.Duration
import java.time.Instant
import java.util.*
import java.util.concurrent.ConcurrentHashMap

open class MockJobStore(private val clock: java.time.Clock = java.time.Clock.systemUTC()) : JobStore {
    val jobs = ConcurrentHashMap<String, JobDefinition>()
    val executions = ConcurrentHashMap<UUID, JobExecution>()
    val seededExecutionsByJob = ConcurrentHashMap<String, UUID>()
    val updatedStatuses = mutableListOf<Pair<UUID, ExecutionStatus>>()

    override suspend fun saveJob(job: JobDefinition) {
        synchronized(executions) {
            jobs[job.id] = job
        }
    }

    override suspend fun registerJobDefinition(job: JobDefinition): JobDefinition = synchronized(executions) {
        val effective = JobStore.mergeRegisteredJobDefinition(jobs[job.id], job)
        jobs[job.id] = effective
        effective
    }

    override suspend fun getJob(jobId: String): JobDefinition? = jobs[jobId]

    override suspend fun listJobs(): List<JobDefinition> = jobs.values.toList()

    private fun normalizeExecution(execution: JobExecution): JobExecution =
        if (execution.payload == null) execution else execution.copy(payload = PayloadCodec.normalize(execution.payload))

    override suspend fun saveExecution(execution: JobExecution) {
        val normalized = normalizeExecution(execution)
        executions[normalized.id] = normalized
    }

    override suspend fun seedInitialExecution(execution: JobExecution): Boolean {
        if (jobs[execution.jobId]?.tombstoned == true) return false
        if (seededExecutionsByJob[execution.jobId] == execution.id) return false
        if (executions.containsKey(execution.id)) {
            seededExecutionsByJob[execution.jobId] = execution.id
            return false
        }
        val hasActiveOrPending = executions.values.any {
            it.jobId == execution.jobId && (
                it.status == ExecutionStatus.PENDING ||
                    it.status == ExecutionStatus.CLAIMED ||
                    it.status == ExecutionStatus.RUNNING
                )
        }
        if (hasActiveOrPending) return false
        seededExecutionsByJob[execution.jobId] = execution.id
        saveExecution(execution)
        return true
    }

    override suspend fun updateExecutionStatus(
        id: UUID,
        status: ExecutionStatus,
        error: String?,
        workerId: String?
    ): Boolean {
        val isTerminal = status.isTerminal
        var updated = false
        executions.computeIfPresent(id) { _, exec ->
            if (workerId != null) {
                val isActive = exec.status == ExecutionStatus.CLAIMED || exec.status == ExecutionStatus.RUNNING
                if (!isActive || exec.workerId != workerId) {
                    return@computeIfPresent exec
                }
            }
            updated = true
            exec.copy(
                status = status,
                error = error,
                workerId = if (status == ExecutionStatus.PENDING) null else exec.workerId,
                startedAt = if (status == ExecutionStatus.PENDING) null else exec.startedAt,
                expiresAt = if (status == ExecutionStatus.PENDING) null else exec.expiresAt,
                completedAt = if (isTerminal) Instant.now(clock) else exec.completedAt
            )
        }
        if (updated) {
            updatedStatuses.add(id to status)
        }
        return updated
    }

    override suspend fun completeExecution(
        id: UUID,
        status: ExecutionStatus,
        error: String?,
        workerId: String?,
        nextExecution: JobExecution?
    ): Boolean {
        val current = executions[id] ?: return false
        if (workerId != null) {
            val isActive = current.status == ExecutionStatus.CLAIMED || current.status == ExecutionStatus.RUNNING
            if (!isActive || current.workerId != workerId) {
                return false
            }
        }
        if (nextExecution != null &&
            jobs[nextExecution.jobId]?.tombstoned != true &&
            !executions.containsKey(nextExecution.id)
        ) {
            saveExecution(nextExecution)
        }
        return updateExecutionStatus(id, status, error, workerId)
    }

    override suspend fun getExecution(id: UUID): JobExecution? = executions[id]

    override suspend fun listExecutions(query: JobExecutionQuery): List<JobExecution> =
        query.selectFrom(executions.values)

    override suspend fun countExecutions(query: JobExecutionQuery): Long {
        val statuses = query.statuses
        if (statuses != null && statuses.isEmpty()) return 0L
        return executions.values.asSequence().filter(query::matches).count().toLong()
    }

    override suspend fun checkHealth(): StoreHealth = StoreHealth(HealthStatus.UP, Duration.ZERO)

    override suspend fun listEligibleExecutions(now: Instant, limit: Int): List<JobExecution> {
        return executions.values.filter {
            val expiresAt = it.expiresAt
            (it.status == ExecutionStatus.PENDING || ((it.status == ExecutionStatus.CLAIMED || it.status == ExecutionStatus.RUNNING) && expiresAt != null && expiresAt <= now))
            && it.scheduledAt <= now 
        }.sortedBy { it.scheduledAt }
        .take(limit)
    }

    override suspend fun claimExecution(id: UUID, workerId: String, leaseDuration: Duration): Boolean = synchronized(executions) {
        var claimed = false
        val now = Instant.now(clock)
        executions.computeIfPresent(id) { _, exec ->
            if (jobs[exec.jobId]?.let { it.paused || it.tombstoned } == true) {
                return@computeIfPresent exec
            }
            val expiresAt = exec.expiresAt
            val isExpired = (exec.status == ExecutionStatus.CLAIMED || exec.status == ExecutionStatus.RUNNING) && expiresAt != null && expiresAt <= now
            if (exec.status == ExecutionStatus.PENDING || isExpired) {
                claimed = true
                exec.copy(
                    status = ExecutionStatus.CLAIMED,
                    workerId = workerId,
                    startedAt = now,
                    expiresAt = now.plus(leaseDuration)
                )
            } else {
                exec
            }
        }
        claimed
    }

    override suspend fun heartbeat(id: UUID, workerId: String, leaseDuration: Duration): Boolean {
        var updated = false
        val now = Instant.now(clock)
        executions.computeIfPresent(id) { _, exec ->
            if ((exec.status == ExecutionStatus.CLAIMED || exec.status == ExecutionStatus.RUNNING) &&
                exec.workerId == workerId && exec.expiresAt?.isAfter(now) == true
            ) {
                updated = true
                exec.copy(expiresAt = now.plus(leaseDuration))
            } else {
                exec
            }
        }
        return updated
    }

    override suspend fun isLockHeld(lockKey: String, excludeExecutionId: UUID?): Boolean {
        val now = Instant.now(clock)
        return executions.values.any { it ->
            val expiresAt = it.expiresAt
            it.id != excludeExecutionId && it.lockKey == lockKey && (it.status == ExecutionStatus.CLAIMED || it.status == ExecutionStatus.RUNNING) && (expiresAt == null || expiresAt > now)
        }
    }

    override suspend fun resetExpiredExecutions(now: Instant): Int {
        var count = 0
        executions.replaceAll { _, exec ->
            val expiresAt = exec.expiresAt
            if ((exec.status == ExecutionStatus.CLAIMED || exec.status == ExecutionStatus.RUNNING) && expiresAt != null && expiresAt <= now) {
                count++
                exec.copy(
                    status = ExecutionStatus.PENDING,
                    workerId = null,
                    expiresAt = null,
                    startedAt = null
                )
            } else {
                exec
            }
        }
        return count
    }

    override suspend fun supersedeExecutionsByLockKey(lockKey: String, excludeExecutionId: UUID?): List<UUID> {
        val superseded = mutableListOf<UUID>()
        executions.replaceAll { id, exec ->
            if (id != excludeExecutionId &&
                exec.lockKey == lockKey &&
                (exec.status == ExecutionStatus.CLAIMED || exec.status == ExecutionStatus.RUNNING)
            ) {
                superseded.add(id)
                exec.copy(status = ExecutionStatus.SUPERSEDED, completedAt = Instant.now(clock))
            } else {
                exec
            }
        }
        return superseded
    }

    override suspend fun cleanupCompletedExecutions(
        before: Instant,
        statuses: Set<ExecutionStatus>,
        limit: Int
    ): Int {
        if (statuses.isEmpty() || limit <= 0) return 0
        val toRemove = executions.values.asSequence()
            .filter { it.status in statuses && it.completedAt != null && it.completedAt < before }
            .take(limit)
            .map { it.id }
            .toList()
        toRemove.forEach { executions.remove(it) }
        return toRemove.size
    }

    override suspend fun replayDeadLetterExecution(
        deadLetterId: UUID,
        replayExecution: JobExecution,
        auditError: String?
    ): Boolean {
        require(replayExecution.status == ExecutionStatus.PENDING) { "replayExecution must have PENDING status" }
        val normalizedReplay = normalizeExecution(replayExecution)
        return synchronized(executions) {
            val existing = executions[deadLetterId] ?: return@synchronized false
            if (existing.status != ExecutionStatus.DEAD_LETTERED) return@synchronized false
            if (existing.jobId != normalizedReplay.jobId) return@synchronized false
            if (jobs[existing.jobId]?.tombstoned == true) return@synchronized false
            if (executions.containsKey(normalizedReplay.id)) return@synchronized false
            executions[deadLetterId] = existing.copy(
                status = ExecutionStatus.REPLAYED,
                error = auditError ?: existing.error,
                completedAt = Instant.now(clock)
            )
            executions[normalizedReplay.id] = normalizedReplay
            updatedStatuses.add(deadLetterId to ExecutionStatus.REPLAYED)
            true
        }
    }

    override suspend fun cancelPendingExecutions(
        jobId: String,
        error: String?
    ): List<UUID> = synchronized(executions) {
        val now = Instant.now(clock)
        val cancelledIds = mutableListOf<UUID>()
        executions.replaceAll { id, exec ->
            if (exec.jobId == jobId && exec.status == ExecutionStatus.PENDING) {
                cancelledIds.add(id)
                updatedStatuses.add(id to ExecutionStatus.CANCELLED)
                exec.copy(
                    status = ExecutionStatus.CANCELLED,
                    error = error ?: exec.error,
                    completedAt = now
                )
            } else {
                exec
            }
        }
        cancelledIds
    }

    override suspend fun deleteJob(jobId: String): Boolean = synchronized(executions) {
        seededExecutionsByJob.remove(jobId)
        jobs.remove(jobId) != null
    }
}
