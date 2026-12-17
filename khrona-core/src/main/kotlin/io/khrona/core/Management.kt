package io.khrona.core

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import java.time.Instant
import java.util.UUID

data class JobExecutionQuery(
    val jobId: String? = null,
    val statuses: Set<ExecutionStatus>? = null,
    val limit: Int = DEFAULT_LIMIT,
    val scheduledFrom: Instant? = null,
    val scheduledUntil: Instant? = null
) {
    init {
        require(limit > 0) { "limit must be positive" }
        if (scheduledFrom != null && scheduledUntil != null) {
            require(!scheduledFrom.isAfter(scheduledUntil)) {
                "scheduledFrom ($scheduledFrom) must not be after scheduledUntil ($scheduledUntil)"
            }
        }
    }

    fun matches(execution: JobExecution): Boolean {
        if (jobId != null && execution.jobId != jobId) return false
        if (statuses != null && execution.status !in statuses) return false
        if (scheduledFrom != null && execution.scheduledAt.isBefore(scheduledFrom)) return false
        if (scheduledUntil != null && execution.scheduledAt.isAfter(scheduledUntil)) return false
        return true
    }

    fun selectFrom(executions: Iterable<JobExecution>): List<JobExecution> {
        return executions.asSequence()
            .filter(::matches)
            .sortedWith(NEWEST_FIRST_COMPARATOR)
            .take(limit)
            .toList()
    }

    companion object {
        const val DEFAULT_LIMIT = 100
        val NEWEST_FIRST_COMPARATOR: Comparator<JobExecution> =
            compareByDescending<JobExecution> { it.scheduledAt }.thenByDescending { it.id.toString() }
    }
}

data class JobProgress(
    val latestExecution: JobExecution?,
    val nextPendingExecution: JobExecution?,
    val activeExecutions: List<JobExecution>,
    val countsByStatus: Map<ExecutionStatus, Int>
)

data class JobOverview(
    val job: JobDefinition,
    val paused: Boolean,
    val hasLocalHandler: Boolean,
    val progress: JobProgress,
    val tombstoned: Boolean = job.tombstoned
)

data class JobControlResult(
    val success: Boolean,
    val affectedExecutionIds: List<UUID> = emptyList(),
    val reason: String? = null
)

data class DeadLetterReplayResult(
    val success: Boolean,
    val sourceExecutionId: UUID,
    val replayedExecutionId: UUID? = null,
    val jobId: String? = null,
    val correlationId: String? = null,
    val replayedAt: Instant? = null,
    val actor: String? = null,
    val auditReason: String? = null,
    val reason: String? = null
)

data class DeadLetterBatchReplayResult(
    val results: List<DeadLetterReplayResult>
) {
    val replayedCount: Int
        get() = results.count { it.success }

    val failedCount: Int
        get() = results.count { !it.success }

    val replayedExecutionIds: List<UUID>
        get() = results.mapNotNull { it.replayedExecutionId }
}

enum class ReconciliationAction {
    REPORT_ONLY,
    PAUSE,
    TOMBSTONE,
    PURGE_IF_EMPTY
}

data class UnregisteredJob(
    val job: JobDefinition,
    val pendingExecutions: Long,
    val activeExecutions: Long,
    val deadLetterExecutions: Long
) {
    val jobId: String
        get() = job.id

    val paused: Boolean
        get() = job.paused

    val tombstoned: Boolean
        get() = job.tombstoned

    val tombstonedAt: Instant?
        get() = job.tombstonedAt
}

data class JobReconciliationEntry(
    val jobId: String,
    val action: ReconciliationAction,
    val result: JobControlResult,
    val pendingExecutionsBefore: Long,
    val activeExecutionsBefore: Long,
    val deadLetterExecutionsBefore: Long,
    val purged: Boolean = false
)

data class ReconciliationResult(
    val action: ReconciliationAction,
    val entries: List<JobReconciliationEntry>
) {
    val matchedCount: Int
        get() = entries.size

    val succeededCount: Int
        get() = entries.count { it.result.success }

    val failedCount: Int
        get() = entries.count { !it.result.success }

    val cancelledExecutionIds: List<UUID>
        get() = entries.flatMap { it.result.affectedExecutionIds }

    val purgedJobIds: List<String>
        get() = entries.filter { it.purged }.map { it.jobId }
}

internal fun formatDeadLetterReplayAuditError(
    originalError: String?,
    replayedExecutionId: UUID,
    replayedAt: Instant,
    actor: String?,
    reason: String?
): String {
    val metadata = buildList {
        add("replayedAs=$replayedExecutionId")
        add("replayedAt=$replayedAt")
        actor?.trim()?.takeIf { it.isNotEmpty() }?.let { add("actor=$it") }
        reason?.trim()?.takeIf { it.isNotEmpty() }?.let { add("reason=$it") }
    }.joinToString(", ")
    val suffix = "[replayed: $metadata]"
    val trimmedOriginal = originalError?.trim()?.takeIf { it.isNotEmpty() }
    return if (trimmedOriginal != null) "$trimmedOriginal | $suffix" else suffix
}

class ShutdownCheckpointException(
    val executionId: UUID,
    val jobId: String
) : CancellationException("Execution $executionId for job $jobId reached shutdown checkpoint")

class ExecutionContext(
    val executionId: UUID,
    val jobId: String,
    val attempt: Int,
    val scheduledAt: Instant,
    val payload: Any?,
    val correlationId: String,
    private val isStopping: () -> Boolean
) {
    suspend fun checkpoint() {
        currentCoroutineContext().ensureActive()
        if (isStopping()) {
            throw ShutdownCheckpointException(executionId, jobId)
        }
    }
}
