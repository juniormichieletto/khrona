package io.khrona.core

import kotlinx.serialization.json.Json
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant
import java.time.ZoneId
import java.util.UUID
import kotlin.time.Duration.Companion.milliseconds

class DslCoverageTest {
    @Test
    fun `Khrona DSL applies duration helpers and creates jobs`() {
        val config = Khrona {
            pollingInterval(250.milliseconds)
            misfireThreshold(500.milliseconds)
            shutdownTimeout(750.milliseconds)
            executionLeaseDuration(1_000.milliseconds)
            heartbeatInterval(250.milliseconds)
            job("dsl-job") {
                description = "covered"
                lockKey = "dsl-lock"
                assertEquals("dsl-job", id)
                assertEquals("covered", description)
                assertEquals("dsl-lock", lockKey)
                org.junit.jupiter.api.Assertions.assertFalse(paused)
                retry {
                    maxAttempts = 2
                    initialDelay = Duration.ofMillis(10)
                    maxDelay = Duration.ofMillis(20)
                    factor = 1.5
                    jitter = 0.0
                    assertEquals(2, maxAttempts)
                    assertEquals(1.5, factor)
                    assertEquals(0.0, jitter)
                }
                timeout = Duration.ofSeconds(1)
                at(Instant.parse("2030-01-01T00:00:00Z"))
                execute {}
            }
        }

        assertEquals(Duration.ofMillis(250), config.pollingInterval)
        assertEquals(Duration.ofMillis(500), config.misfireThreshold)
        assertEquals(Duration.ofMillis(750), config.shutdownTimeout)
        assertEquals(Duration.ofMillis(1_000), config.executionLeaseDuration)
        assertEquals(Duration.ofMillis(250), config.heartbeatInterval)
        val job = config.jobs.single()
        assertEquals("covered", job.description)
        assertEquals("dsl-lock", job.lockKey)
        assertEquals(2, job.retryPolicy.maxAttempts)
        assertEquals(1.5, job.retryPolicy.factor)
        assertEquals(0.0, job.retryPolicy.jitter)
        assertEquals(Duration.ofSeconds(1), job.timeout)
        org.junit.jupiter.api.Assertions.assertFalse(job.paused)
        assertTrue(job.trigger is OneTimeTrigger)
        org.junit.jupiter.api.Assertions.assertFalse(RetentionPolicy().apply { enabled = false }.enabled)
    }

    @Test
    fun `JobBuilder supports all trigger helpers and rejects duplicate triggers`() {
        assertTrue(JobBuilder("every-kotlin").apply {
            every(1_000.milliseconds)
            execute {}
        }.build().trigger is IntervalTrigger)

        assertTrue(JobBuilder("once").apply {
            once()
            execute {}
        }.build().trigger is OneTimeTrigger)

        val zoneTrigger = JobBuilder("zone").apply {
            cron("0 9 * * *", ZoneId.of("Europe/London"))
            execute {}
        }.build().trigger as CronTrigger
        assertEquals("0 9 * * *", zoneTrigger.expression)
        assertEquals("zone", zoneTrigger.context)
        assertEquals("Europe/London", zoneTrigger.timeZone)

        listOf<(JobBuilder) -> Unit>(
            { it.every(Duration.ofMinutes(1)) },
            { it.once() },
            { it.at(Instant.now()) },
            { it.cron("0 0 * * *") },
            { it.cron("0 0 * * *", "UTC") }
        ).forEach { secondTrigger ->
            assertThrows(IllegalStateException::class.java) {
                JobBuilder("duplicate").apply {
                    every(Duration.ofMinutes(1))
                    secondTrigger(this)
                    execute {}
                }
            }
        }
    }

    @Test
    fun `JobBuilder rejects missing handler`() {
        assertThrows(IllegalArgumentException::class.java) {
            JobBuilder("missing-handler").apply {
                every(Duration.ofMinutes(1))
            }.build()
        }
    }

    @Test
    fun `RetryPolicy covers validation and delay branches`() {
        assertEquals(Duration.ZERO, RetryPolicy(jitter = 0.0).calculateDelay(0))
        assertEquals(Duration.ofMillis(100), RetryPolicy(
            initialDelay = Duration.ofMillis(100),
            maxDelay = Duration.ofMillis(100),
            factor = 2.0,
            jitter = 0.0
        ).calculateDelay(3))
        assertTrue(RetryPolicy(
            initialDelay = Duration.ZERO,
            maxDelay = Duration.ZERO,
            jitter = 1.0
        ).calculateDelay(1).isZero)

        val jitterPolicy = RetryPolicy(
            initialDelay = Duration.ofMillis(1_000),
            maxDelay = Duration.ofMillis(5_000),
            factor = 2.0,
            jitter = 0.2
        )
        repeat(20) {
            val d = jitterPolicy.calculateDelay(1).toMillis()
            assertTrue(d in 800L..1_200L, "Expected delay in 800..1200ms, got $d")
        }

        assertThrows(IllegalArgumentException::class.java) {
            RetryPolicy(initialDelay = Duration.ofMillis(-1))
        }
        assertThrows(IllegalArgumentException::class.java) {
            RetryPolicy(maxDelay = Duration.ofMillis(-1))
        }
        assertThrows(IllegalArgumentException::class.java) {
            RetryPolicy(initialDelay = Duration.ofSeconds(2), maxDelay = Duration.ofSeconds(1))
        }
        assertThrows(IllegalArgumentException::class.java) {
            RetryPolicy(jitter = -0.1)
        }
    }

    @Test
    fun `serializers round trip primitive values`() {
        val duration = Duration.ofMillis(123)
        val instant = Instant.parse("2030-01-01T00:00:00Z")
        val uuid = UUID.randomUUID()

        assertEquals("\"PT0.123S\"", Json.encodeToString(DurationSerializer, duration))
        assertEquals(duration, Json.decodeFromString(DurationSerializer, "\"PT0.123S\""))
        assertEquals("\"2030-01-01T00:00:00Z\"", Json.encodeToString(InstantSerializer, instant))
        assertEquals(instant, Json.decodeFromString(InstantSerializer, "\"2030-01-01T00:00:00Z\""))
        assertEquals("\"$uuid\"", Json.encodeToString(UUIDSerializer, uuid))
        assertEquals(uuid, Json.decodeFromString(UUIDSerializer, "\"$uuid\""))
    }

    @Test
    fun `data classes expose generated copy component and string methods`() {
        val execution = JobExecution(jobId = "generated", scheduledAt = Instant.now(), payload = "payload")
        val copiedExecution = execution.copy(attempt = 2)
        val job = JobDefinition(id = "generated", trigger = IntervalTrigger(Duration.ofMinutes(1)))
        val copiedJob = job.copy(description = "description")

        assertEquals("generated", execution.component2())
        assertEquals(2, copiedExecution.attempt)
        assertEquals("generated", job.component1())
        assertEquals("description", copiedJob.description)
        assertTrue(execution.toString().contains("generated"))
        assertTrue(job.toString().contains("generated"))
        assertEquals(execution, execution.copy())
        assertEquals(job, job.copy())
        assertNotNull(execution.hashCode())
        assertNotNull(job.hashCode())
        assertNull(copiedJob.timeout)
    }

    @Test
    fun `JobStore default seedInitialExecution delegates to getExecution and saveExecution`() = kotlinx.coroutines.runBlocking {
        val delegate = MockJobStore()
        val store = object : JobStore by delegate {
            override suspend fun seedInitialExecution(execution: JobExecution): Boolean {
                return super.seedInitialExecution(execution)
            }
        }
        val exec = JobExecution(jobId = "default-seed", scheduledAt = Instant.now())
        assertTrue(store.seedInitialExecution(exec))
        org.junit.jupiter.api.Assertions.assertFalse(store.seedInitialExecution(exec))

        val otherExec = JobExecution(jobId = "other-job", scheduledAt = Instant.EPOCH)
        store.saveExecution(otherExec)
        assertTrue(store.listEligibleExecutions(Instant.now(), limit = 0, jobIds = null).isEmpty())
        assertTrue(store.listEligibleExecutions(Instant.now(), limit = 5, jobIds = emptySet()).isEmpty())
        assertEquals(2, store.listEligibleExecutions(Instant.now(), limit = 5, jobIds = null).size)
        assertEquals(
            listOf(otherExec.id),
            store.listEligibleExecutions(Instant.now(), limit = 1, jobIds = setOf("other-job")).map { it.id }
        )

        // Default completeExecution must update status before saving nextExecution so a stale worker never writes follow-ups
        val losingOwnerDelegate = object : MockJobStore() {
            override suspend fun updateExecutionStatus(
                id: UUID,
                status: ExecutionStatus,
                error: String?,
                workerId: String?
            ): Boolean = false
        }
        val losingStore = object : JobStore by losingOwnerDelegate {
            override suspend fun completeExecution(
                id: UUID,
                status: ExecutionStatus,
                error: String?,
                workerId: String?,
                nextExecution: JobExecution?
            ): Boolean = super.completeExecution(id, status, error, workerId, nextExecution)
        }
        val activeExec = JobExecution(
            jobId = "default-complete",
            scheduledAt = Instant.EPOCH,
            status = ExecutionStatus.RUNNING,
            workerId = "worker-1"
        )
        val followUpExec = JobExecution(jobId = "default-complete", scheduledAt = Instant.EPOCH.plusSeconds(60))
        losingOwnerDelegate.saveExecution(activeExec)
        org.junit.jupiter.api.Assertions.assertFalse(
            losingStore.completeExecution(
                id = activeExec.id,
                status = ExecutionStatus.SUCCESS,
                workerId = "worker-1",
                nextExecution = followUpExec
            )
        )
        assertNull(
            losingOwnerDelegate.getExecution(followUpExec.id),
            "Default completeExecution must not save nextExecution when updateExecutionStatus returns false"
        )

        val defaultCompleteStore = object : JobStore by delegate {
            override suspend fun completeExecution(
                id: UUID,
                status: ExecutionStatus,
                error: String?,
                workerId: String?,
                nextExecution: JobExecution?
            ): Boolean = super.completeExecution(id, status, error, workerId, nextExecution)
        }
        assertTrue(defaultCompleteStore.completeExecution(exec.id, ExecutionStatus.SUCCESS, nextExecution = followUpExec))
        assertEquals(ExecutionStatus.PENDING, delegate.getExecution(followUpExec.id)?.status)
        assertTrue(defaultCompleteStore.completeExecution(otherExec.id, ExecutionStatus.SUCCESS, nextExecution = followUpExec))
        assertTrue(defaultCompleteStore.completeExecution(otherExec.id, ExecutionStatus.FAILED, error = "err", nextExecution = null))

        // Default checkHealth and countExecutions fallbacks on custom JobStore
        assertEquals(HealthStatus.UP, store.checkHealth().status)
        assertEquals(1L, store.countExecutions(JobExecutionQuery(jobId = "other-job", limit = 1)))

        val failingHealthStore = object : JobStore by delegate {
            override suspend fun listJobs(): List<JobDefinition> = throw IllegalStateException("store unavailable")
        }
        val downHealth = failingHealthStore.checkHealth()
        assertEquals(HealthStatus.DOWN, downHealth.status)
        assertEquals("IllegalStateException", downHealth.errorType)
        assertEquals("store unavailable", downHealth.detail)

        val cancellingHealthStore = object : JobStore by delegate {
            override suspend fun listJobs(): List<JobDefinition> = throw kotlinx.coroutines.CancellationException("cancelled")
        }
        assertThrows(kotlinx.coroutines.CancellationException::class.java) {
            kotlinx.coroutines.runBlocking { cancellingHealthStore.checkHealth() }
        }

        // Default replayDeadLetterExecution, cancelPendingExecutions, and deleteJob fallbacks on custom JobStore
        val replayDelegate = MockJobStore()
        val replayDefaultStore = object : JobStore by replayDelegate {
            override suspend fun replayDeadLetterExecution(
                deadLetterId: UUID,
                replayExecution: JobExecution,
                auditError: String?
            ): Boolean = super.replayDeadLetterExecution(deadLetterId, replayExecution, auditError)

            override suspend fun cancelPendingExecutions(jobId: String, error: String?): List<UUID> =
                super.cancelPendingExecutions(jobId, error)
        }
        val activeJob = JobDefinition(id = "default-ops-job", trigger = IntervalTrigger(Duration.ofMinutes(1)))
        val tombJob = JobDefinition(id = "default-tomb-job", trigger = IntervalTrigger(Duration.ofMinutes(1)), tombstoned = true)
        replayDelegate.saveJob(activeJob)
        replayDelegate.saveJob(tombJob)

        val missingDlqId = UUID.randomUUID()
        val pendingRow = JobExecution(jobId = activeJob.id, scheduledAt = Instant.EPOCH, status = ExecutionStatus.PENDING, error = "keep-err")
        val dlqRow = JobExecution(jobId = activeJob.id, scheduledAt = Instant.EPOCH, status = ExecutionStatus.DEAD_LETTERED, error = "orig-err")
        val dlqRowNullAudit = JobExecution(jobId = activeJob.id, scheduledAt = Instant.EPOCH, status = ExecutionStatus.DEAD_LETTERED, error = "keep-audit")
        val tombDlqRow = JobExecution(jobId = tombJob.id, scheduledAt = Instant.EPOCH, status = ExecutionStatus.DEAD_LETTERED)
        listOf(pendingRow, dlqRow, dlqRowNullAudit, tombDlqRow).forEach { replayDelegate.saveExecution(it) }

        assertThrows(IllegalArgumentException::class.java) {
            kotlinx.coroutines.runBlocking {
                replayDefaultStore.replayDeadLetterExecution(
                    dlqRow.id,
                    JobExecution(jobId = activeJob.id, scheduledAt = Instant.now(), status = ExecutionStatus.RUNNING)
                )
            }
        }
        org.junit.jupiter.api.Assertions.assertFalse(replayDefaultStore.replayDeadLetterExecution(missingDlqId, JobExecution(jobId = activeJob.id, scheduledAt = Instant.now())))
        org.junit.jupiter.api.Assertions.assertFalse(replayDefaultStore.replayDeadLetterExecution(pendingRow.id, JobExecution(jobId = activeJob.id, scheduledAt = Instant.now())))
        org.junit.jupiter.api.Assertions.assertFalse(replayDefaultStore.replayDeadLetterExecution(dlqRow.id, JobExecution(jobId = "other", scheduledAt = Instant.now())))
        org.junit.jupiter.api.Assertions.assertFalse(replayDefaultStore.replayDeadLetterExecution(tombDlqRow.id, JobExecution(jobId = tombJob.id, scheduledAt = Instant.now())))
        org.junit.jupiter.api.Assertions.assertFalse(replayDefaultStore.replayDeadLetterExecution(dlqRow.id, JobExecution(id = pendingRow.id, jobId = activeJob.id, scheduledAt = Instant.now())))

        val replayExec1 = JobExecution(jobId = activeJob.id, scheduledAt = Instant.now())
        assertTrue(replayDefaultStore.replayDeadLetterExecution(dlqRow.id, replayExec1, auditError = "replayed-audit"))
        assertEquals(ExecutionStatus.REPLAYED, replayDelegate.getExecution(dlqRow.id)?.status)
        assertEquals("replayed-audit", replayDelegate.getExecution(dlqRow.id)?.error)
        assertEquals(ExecutionStatus.PENDING, replayDelegate.getExecution(replayExec1.id)?.status)

        val replayExec2 = JobExecution(jobId = activeJob.id, scheduledAt = Instant.now())
        assertTrue(replayDefaultStore.replayDeadLetterExecution(dlqRowNullAudit.id, replayExec2, auditError = null))
        assertEquals("keep-audit", replayDelegate.getExecution(dlqRowNullAudit.id)?.error)

        // When updateExecutionStatus returns false in default replay/cancel, neither mutates or includes IDs
        val rejectingStore = object : JobStore by losingOwnerDelegate {
            override suspend fun replayDeadLetterExecution(
                deadLetterId: UUID,
                replayExecution: JobExecution,
                auditError: String?
            ): Boolean = super.replayDeadLetterExecution(deadLetterId, replayExecution, auditError)

            override suspend fun cancelPendingExecutions(jobId: String, error: String?): List<UUID> =
                super.cancelPendingExecutions(jobId, error)
        }
        val rejectDlq = JobExecution(jobId = activeJob.id, scheduledAt = Instant.EPOCH, status = ExecutionStatus.DEAD_LETTERED)
        val rejectPending = JobExecution(jobId = activeJob.id, scheduledAt = Instant.EPOCH, status = ExecutionStatus.PENDING)
        losingOwnerDelegate.saveExecution(rejectDlq)
        losingOwnerDelegate.saveExecution(rejectPending)
        val skippedReplay = JobExecution(jobId = activeJob.id, scheduledAt = Instant.now())
        org.junit.jupiter.api.Assertions.assertFalse(rejectingStore.replayDeadLetterExecution(rejectDlq.id, skippedReplay))
        assertNull(losingOwnerDelegate.getExecution(skippedReplay.id))
        assertTrue(rejectingStore.cancelPendingExecutions(activeJob.id, error = "stopped").isEmpty())

        // Default cancelPendingExecutions preserves error when null and overwrites when non-null
        val cancelledDefault = replayDefaultStore.cancelPendingExecutions(activeJob.id, error = null)
        assertEquals(setOf(pendingRow.id, replayExec1.id, replayExec2.id), cancelledDefault.toSet())
        assertEquals("keep-err", replayDelegate.getExecution(pendingRow.id)?.error)
        val extraPending = JobExecution(jobId = activeJob.id, scheduledAt = Instant.EPOCH, status = ExecutionStatus.PENDING)
        replayDelegate.saveExecution(extraPending)
        assertEquals(listOf(extraPending.id), replayDefaultStore.cancelPendingExecutions(activeJob.id, error = "custom-cancel"))
        assertEquals("custom-cancel", replayDelegate.getExecution(extraPending.id)?.error)

        // Default deleteJob throws UnsupportedOperationException
        assertThrows(UnsupportedOperationException::class.java) {
            kotlinx.coroutines.runBlocking { store.deleteJob("any-job") }
        }
    }
}
