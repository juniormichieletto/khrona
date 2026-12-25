package io.khrona.store.memory

import io.khrona.core.ExecutionStatus
import io.khrona.core.HealthStatus
import io.khrona.core.JobDefinition
import io.khrona.core.JobExecution
import io.khrona.core.JobExecutionQuery
import io.khrona.core.JobStore
import io.khrona.core.PayloadCodec
import io.khrona.core.StoreHealth
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

class MemoryJobStore : JobStore {
    private val jobs = ConcurrentHashMap<String, JobDefinition>()
    private val executions = ConcurrentHashMap<UUID, JobExecution>()
    private val seededExecutionsByJob = ConcurrentHashMap<String, UUID>()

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
        executions.compute(normalized.id) { _, existing ->
            if (existing != null && normalized.status == ExecutionStatus.PENDING && existing.status != ExecutionStatus.PENDING) {
                existing
            } else {
                normalized
            }
        }
    }

    override suspend fun saveExecutionIfAbsent(execution: JobExecution): Boolean {
        val normalized = normalizeExecution(execution)
        return executions.putIfAbsent(normalized.id, normalized) == null
    }

    override suspend fun seedInitialExecution(execution: JobExecution): Boolean {
        val normalized = normalizeExecution(execution)
        return synchronized(executions) {
            if (jobs[normalized.jobId]?.tombstoned == true) return false
            if (seededExecutionsByJob[normalized.jobId] == normalized.id) return false
            if (executions.containsKey(normalized.id)) {
                seededExecutionsByJob[normalized.jobId] = normalized.id
                return false
            }
            val hasActiveOrPending = executions.values.any {
                it.jobId == normalized.jobId && (
                    it.status == ExecutionStatus.PENDING ||
                        it.status == ExecutionStatus.CLAIMED ||
                        it.status == ExecutionStatus.RUNNING
                    )
            }
            if (hasActiveOrPending) return false
            seededExecutionsByJob[normalized.jobId] = normalized.id
            executions[normalized.id] = normalized
            true
        }
    }

    override suspend fun updateExecutionStatus(
        id: UUID,
        status: ExecutionStatus,
        error: String?,
        workerId: String?
    ): Boolean = completeExecution(id, status, error, workerId, null)

    override suspend fun completeExecution(
        id: UUID,
        status: ExecutionStatus,
        error: String?,
        workerId: String?,
        nextExecution: JobExecution?
    ): Boolean {
        val normalizedNext = nextExecution?.let(::normalizeExecution)
        return synchronized(executions) {
            var updated = false
            val now = Instant.now()
            executions.computeIfPresent(id) { _, exec ->
                if (workerId != null) {
                    val isActive = exec.status == ExecutionStatus.CLAIMED || exec.status == ExecutionStatus.RUNNING
                    val isUnexpired = exec.expiresAt?.isAfter(now) == true
                    if (!isActive || exec.workerId != workerId || !isUnexpired) {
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
                    completedAt = if (status.isTerminal) now else exec.completedAt
                )
            }
            if (updated && normalizedNext != null && jobs[normalizedNext.jobId]?.tombstoned != true) {
                executions.putIfAbsent(normalizedNext.id, normalizedNext)
            }
            updated
        }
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
        return listEligibleExecutions(now, limit, null)
    }

    override suspend fun listEligibleExecutions(
        now: Instant,
        limit: Int,
        jobIds: Set<String>?
    ): List<JobExecution> {
        if (limit <= 0 || (jobIds != null && jobIds.isEmpty())) return emptyList()
        return executions.values.filter { it ->
            val expiresAt = it.expiresAt
            (jobIds == null || it.jobId in jobIds) &&
                (it.status == ExecutionStatus.PENDING ||
                    ((it.status == ExecutionStatus.CLAIMED || it.status == ExecutionStatus.RUNNING) &&
                        expiresAt != null && expiresAt <= now)) &&
                it.scheduledAt <= now
        }.sortedBy { it.scheduledAt }
            .take(limit)
    }

    override suspend fun claimExecution(id: UUID, workerId: String, leaseDuration: Duration): Boolean = synchronized(executions) {
        var claimed = false
        val now = Instant.now()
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
        val now = Instant.now()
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
        val now = Instant.now()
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
                exec.copy(status = ExecutionStatus.SUPERSEDED, completedAt = Instant.now())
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
            .filter {
                val completedAt = it.completedAt
                it.status in statuses && completedAt != null && completedAt < before
            }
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
                completedAt = Instant.now()
            )
            executions[normalizedReplay.id] = normalizedReplay
            true
        }
    }

    override suspend fun cancelPendingExecutions(
        jobId: String,
        error: String?
    ): List<UUID> = synchronized(executions) {
        val now = Instant.now()
        val cancelledIds = mutableListOf<UUID>()
        executions.replaceAll { id, exec ->
            if (exec.jobId == jobId && exec.status == ExecutionStatus.PENDING) {
                cancelledIds.add(id)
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
