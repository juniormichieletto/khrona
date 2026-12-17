package io.khrona.compatibility

import io.khrona.core.ConcurrencyPolicy
import io.khrona.core.ExecutionStatus
import io.khrona.core.IntervalTrigger
import io.khrona.core.JobDefinition
import io.khrona.core.JobExecution
import io.khrona.core.JobExecutionQuery
import io.khrona.core.JobStore
import io.khrona.core.Khrona
import io.khrona.core.MisfirePolicy
import io.khrona.core.Scheduler
import io.khrona.ktor.Khrona as KtorKhrona
import io.khrona.ktor.KhronaPlugin
import io.khrona.ktor.installKhrona
import io.khrona.ktor.scheduler
import io.khrona.store.jdbc.JdbcDialect
import io.khrona.store.memory.MemoryJobStore
import io.ktor.server.application.plugin
import io.ktor.server.testing.testApplication
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

/**
 * Older supported consumer & SPI compatibility fixture (v0.6/v0.7 baseline).
 *
 * Compiled in an isolated Gradle sourceSet without `internal` friend-path access so any
 * source-incompatible change to existing consumer DSLs, standalone Scheduler calls, Ktor plugin
 * extensions, or minimal custom `JobStore` / `JdbcDialect` SPI implementations fails `check`.
 */
class LegacyConsumerCompatibilityTest {

    @Test
    fun `legacy Ktor plugin DSL and standalone Scheduler consumer patterns compile and execute`() {
        val observedPayload = CompletableDeferred<Map<*, *>>()
        var khronaScheduler: Scheduler? = null
        var aliasScheduler: Scheduler? = null

        testApplication {
            application {
                installKhrona {
                    store = MemoryJobStore()
                    pollingInterval(30.milliseconds)
                    misfireThreshold(30.seconds)
                    shutdownTimeout(2.seconds)
                    executionLeaseDuration(5.seconds)
                    heartbeatInterval(1.seconds)
                    retention {
                        enabled = true
                        maxAge(1.minutes)
                        cleanupInterval(1.minutes)
                    }
                    job("legacy-startup-job") {
                        description = "Classic pre-1.0 DSL job"
                        every(Duration.ofMinutes(10))
                        concurrencyPolicy = ConcurrencyPolicy.FORBID
                        misfirePolicy = MisfirePolicy.FIRE_NOW
                        timeout(Duration.ofSeconds(10))
                        retry {
                            maxAttempts = 2
                            initialDelay(Duration.ofMillis(50))
                            maxDelay(Duration.ofSeconds(1))
                            factor = 2.0
                            jitter = 0.0
                        }
                        execute {
                            // Classic parameterless lambda
                        }
                    }
                }

                khronaScheduler = plugin(KhronaPlugin).scheduler
                aliasScheduler = plugin(KtorKhrona).scheduler
                runBlocking {
                    scheduler {
                        job("legacy-manual-job") {
                            once()
                            timeout(5.seconds)
                            retry {
                                maxAttempts = 2
                                initialDelay(25.milliseconds)
                                maxDelay(200.milliseconds)
                            }
                            execute { payload ->
                                @Suppress("UNCHECKED_CAST")
                                val data = payload as? Map<String, Any?>
                                if (data != null && data["legacyId"] == 123L) {
                                    observedPayload.complete(data)
                                }
                            }
                        }
                    }
                }
            }

            startApplication()

            runBlocking {
                assertEquals(khronaScheduler, aliasScheduler)
                khronaScheduler!!.trigger(
                    "legacy-manual-job",
                    payload = mapOf("legacyId" to 123, "tags" to listOf("v06", "compat"))
                )
                val captured = withTimeout(5_000) { observedPayload.await() }
                assertEquals(123L, captured["legacyId"])
                assertEquals(listOf("v06", "compat"), captured["tags"])
            }
        }
    }

    @Test
    fun `standalone Scheduler and minimal custom JobStore and JdbcDialect SPI defaults remain compatible`() = runBlocking {
        val minimalStore = MinimalLegacyJobStore()
        val config = Khrona {
            store = minimalStore
            pollingInterval = Duration.ofMillis(25)
            job("minimal-spi-job") {
                every(1.minutes)
                execute { }
            }
        }
        val scheduler = Scheduler(config)
        val definition = config.jobs.single()

        // Exercises default methods added after v0.6 on a minimal custom JobStore:
        val registered = minimalStore.registerJobDefinition(definition)
        assertEquals(definition.id, registered.id)

        val seeded = JobExecution(jobId = definition.id, scheduledAt = Instant.now().minusSeconds(5))
        assertTrue(minimalStore.seedInitialExecution(seeded))
        assertFalse(minimalStore.seedInitialExecution(seeded))
        assertEquals(1L, minimalStore.countExecutions(JobExecutionQuery(jobId = definition.id)))
        assertEquals(
            listOf(seeded.id),
            minimalStore.listEligibleExecutions(Instant.now(), limit = 10, jobIds = setOf(definition.id)).map { it.id }
        )
        assertTrue(minimalStore.checkHealth().status.name == "UP")

        assertTrue(minimalStore.claimExecution(seeded.id, "w-1", Duration.ofMinutes(1)))
        val nextRun = JobExecution(jobId = definition.id, scheduledAt = Instant.now().plusSeconds(60))
        assertTrue(
            minimalStore.completeExecution(
                id = seeded.id,
                status = ExecutionStatus.SUCCESS,
                workerId = "w-1",
                nextExecution = nextRun
            )
        )
        assertEquals(ExecutionStatus.PENDING, minimalStore.getExecution(nextRun.id)?.status)
        assertEquals(listOf(nextRun.id), minimalStore.cancelPendingExecutions(definition.id, "cancelled"))

        val dlq = JobExecution(jobId = definition.id, scheduledAt = Instant.now(), status = ExecutionStatus.DEAD_LETTERED)
        minimalStore.saveExecution(dlq)
        val replay = JobExecution(jobId = definition.id, scheduledAt = Instant.now())
        assertTrue(minimalStore.replayDeadLetterExecution(dlq.id, replay, "replayed"))
        assertEquals(ExecutionStatus.REPLAYED, minimalStore.getExecution(dlq.id)?.status)

        assertThrows(UnsupportedOperationException::class.java) {
            runBlocking { minimalStore.deleteJob(definition.id) }
        }
        scheduler.stop()

        // Minimal custom JdbcDialect implementing only baseline abstract methods still compiles and supplies defaults
        val dialect: JdbcDialect = MinimalLegacyJdbcDialect()
        assertTrue(dialect.selectJobForClaimSql().contains("khrona_jobs"))
        assertEquals("SELECT * FROM khrona_executions", dialect.listEligibleExecutionsSql(2))
        assertTrue(dialect.listExecutionsSql(true, 1, false, false).contains("ORDER BY scheduled_at DESC"))
        assertTrue(dialect.countExecutionsSql(true, 0, false, false).contains("SELECT COUNT(*)"))
        assertEquals("SELECT 1", dialect.healthCheckSql())
    }

    private class MinimalLegacyJobStore : JobStore {
        private val jobs = ConcurrentHashMap<String, JobDefinition>()
        private val executions = ConcurrentHashMap<UUID, JobExecution>()

        override suspend fun saveJob(job: JobDefinition) {
            jobs[job.id] = job
        }

        override suspend fun getJob(jobId: String): JobDefinition? = jobs[jobId]

        override suspend fun listJobs(): List<JobDefinition> = jobs.values.toList()

        override suspend fun saveExecution(execution: JobExecution) {
            executions[execution.id] = execution
        }

        override suspend fun updateExecutionStatus(
            id: UUID,
            status: ExecutionStatus,
            error: String?,
            workerId: String?
        ): Boolean {
            val current = executions[id] ?: return false
            if (workerId != null && (current.workerId != workerId ||
                    (current.status != ExecutionStatus.CLAIMED && current.status != ExecutionStatus.RUNNING))
            ) {
                return false
            }
            executions[id] = current.copy(
                status = status,
                error = error,
                workerId = if (status == ExecutionStatus.PENDING) null else current.workerId,
                startedAt = if (status == ExecutionStatus.PENDING) null else current.startedAt,
                expiresAt = if (status == ExecutionStatus.PENDING) null else current.expiresAt,
                completedAt = if (status.isTerminal) Instant.now() else current.completedAt
            )
            return true
        }

        override suspend fun getExecution(id: UUID): JobExecution? = executions[id]

        override suspend fun listExecutions(query: JobExecutionQuery): List<JobExecution> =
            query.selectFrom(executions.values)

        override suspend fun listEligibleExecutions(now: Instant, limit: Int): List<JobExecution> =
            executions.values
                .filter { it.status == ExecutionStatus.PENDING && !it.scheduledAt.isAfter(now) }
                .sortedBy { it.scheduledAt }
                .take(limit)

        override suspend fun claimExecution(id: UUID, workerId: String, leaseDuration: Duration): Boolean {
            val current = executions[id] ?: return false
            if (current.status != ExecutionStatus.PENDING) return false
            if (jobs[current.jobId]?.let { it.paused || it.tombstoned } == true) return false
            val now = Instant.now()
            executions[id] = current.copy(
                status = ExecutionStatus.CLAIMED,
                workerId = workerId,
                startedAt = now,
                expiresAt = now.plus(leaseDuration)
            )
            return true
        }

        override suspend fun heartbeat(id: UUID, workerId: String, leaseDuration: Duration): Boolean {
            val current = executions[id] ?: return false
            val now = Instant.now()
            if (current.workerId != workerId || current.expiresAt?.isAfter(now) != true) return false
            executions[id] = current.copy(expiresAt = now.plus(leaseDuration))
            return true
        }

        override suspend fun isLockHeld(lockKey: String, excludeExecutionId: UUID?): Boolean =
            executions.values.any {
                it.id != excludeExecutionId &&
                    it.lockKey == lockKey &&
                    (it.status == ExecutionStatus.CLAIMED || it.status == ExecutionStatus.RUNNING)
            }

        override suspend fun resetExpiredExecutions(now: Instant): Int = 0

        override suspend fun supersedeExecutionsByLockKey(lockKey: String, excludeExecutionId: UUID?): List<UUID> =
            emptyList()

        override suspend fun cleanupCompletedExecutions(
            before: Instant,
            statuses: Set<ExecutionStatus>,
            limit: Int
        ): Int = 0
    }

    private class MinimalLegacyJdbcDialect : JdbcDialect {
        override fun upsertJobSql(): String = "MERGE INTO khrona_jobs KEY(id) VALUES (?, ?)"
        override fun upsertExecutionSql(): String = "MERGE INTO khrona_executions KEY(id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
        override fun claimExecutionSql(): String = "UPDATE khrona_executions SET status = 'CLAIMED' WHERE id = ?"
        override fun listEligibleExecutionsSql(): String = "SELECT * FROM khrona_executions"
        override fun heartbeatSql(): String = "UPDATE khrona_executions SET expires_at = ? WHERE id = ? AND claimed_by = ? AND expires_at > ?"
        override fun isLockHeldSql(excludeId: Boolean): String = "SELECT COUNT(*) FROM khrona_executions"
        override fun resetExpiredExecutionsSql(): String = "UPDATE khrona_executions SET status = 'PENDING'"
        override fun cleanupCompletedExecutionsSql(statusCount: Int): String = "DELETE FROM khrona_executions"
    }
}
