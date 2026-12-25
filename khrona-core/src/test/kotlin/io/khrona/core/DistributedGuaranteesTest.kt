@file:OptIn(kotlinx.coroutines.ExperimentalCoroutinesApi::class)
package io.khrona.core

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.TestCoroutineScheduler
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset
import java.util.UUID

class DistributedGuaranteesTest {

    private class TestClock(private val time: TestCoroutineScheduler) : Clock() {
        override fun getZone(): ZoneId = ZoneOffset.UTC
        override fun withZone(zone: ZoneId?): Clock = this
        override fun instant(): Instant = Instant.ofEpochMilli(time.currentTime)
    }

    @Test
    fun `stale owner is rejected on heartbeat and completion after peer reclaim`() = runTest {
        val clock = TestClock(testScheduler)
        val store = MockJobStore(clock)
        val execution = JobExecution(jobId = "fenced-job", scheduledAt = Instant.EPOCH)
        store.saveJob(JobDefinition(id = "fenced-job", trigger = OneTimeTrigger(Instant.EPOCH), handler = {}))
        store.saveExecution(execution)

        assertTrue(store.claimExecution(execution.id, "worker-a:c1", Duration.ofSeconds(2)))
        assertTrue(store.updateExecutionStatus(execution.id, ExecutionStatus.RUNNING, workerId = "worker-a:c1"))

        // Advance past worker-a's lease expiry; worker-b reclaims the same execution.
        advanceTimeBy(2500)
        assertTrue(store.claimExecution(execution.id, "worker-b:c2", Duration.ofSeconds(5)))

        // Stale worker-a must be rejected for heartbeat, completion, and follow-up scheduling.
        val phantomFollowUp = JobExecution(id = UUID.randomUUID(), jobId = "fenced-job", scheduledAt = Instant.EPOCH.plusSeconds(60))
        assertFalse(store.heartbeat(execution.id, "worker-a:c1", Duration.ofSeconds(10)))
        assertFalse(
            store.completeExecution(
                id = execution.id,
                status = ExecutionStatus.FAILED,
                error = "stale failure",
                workerId = "worker-a:c1",
                nextExecution = phantomFollowUp
            )
        )
        assertNull(store.getExecution(phantomFollowUp.id))

        // Current owner worker-b completes cleanly.
        assertTrue(
            store.completeExecution(
                id = execution.id,
                status = ExecutionStatus.SUCCESS,
                workerId = "worker-b:c2"
            )
        )
        assertEquals(ExecutionStatus.SUCCESS, store.getExecution(execution.id)?.status)
    }

    @Test
    fun `resetExpiredExecutions preserves executionId and does not increment attempt on crash recovery`() = runTest {
        val clock = TestClock(testScheduler)
        val store = MockJobStore(clock)
        val execution = JobExecution(jobId = "crash-job", scheduledAt = Instant.EPOCH, attempt = 1)
        store.saveJob(JobDefinition(id = "crash-job", trigger = OneTimeTrigger(Instant.EPOCH), handler = {}))
        store.saveExecution(execution)

        assertTrue(store.claimExecution(execution.id, "killed-worker:c1", Duration.ofSeconds(5)))
        assertTrue(store.updateExecutionStatus(execution.id, ExecutionStatus.RUNNING, workerId = "killed-worker:c1"))

        // Simulate SIGKILL: worker stops without completing or releasing; lease expires.
        advanceTimeBy(6000)
        assertEquals(1, store.resetExpiredExecutions(clock.instant()))

        val recovered = store.getExecution(execution.id)!!
        assertEquals(execution.id, recovered.id)
        assertEquals(ExecutionStatus.PENDING, recovered.status)
        assertEquals(1, recovered.attempt, "Crash recovery via lease expiry must not increment attempt")
        assertNull(recovered.workerId)
        assertNull(recovered.expiresAt)
        assertNull(recovered.startedAt)
    }

    @Test
    fun `retry allocates a new executionId with incremented attempt while preserving correlationId`() = runTest {
        val clock = TestClock(testScheduler)
        val store = MockJobStore(clock)
        val seen = mutableListOf<Triple<UUID, Int, String?>>()
        val config = KhronaConfig().apply {
            this.store = store
            job("idempotency-job") {
                once()
                retry {
                    maxAttempts = 2
                    initialDelay(Duration.ofSeconds(1))
                }
                execute {
                    seen.add(Triple(executionId, attempt, correlationId))
                    if (seen.size == 1) throw IllegalStateException("transient failure")
                }
            }
        }
        config.jobs.forEach { store.saveJob(it) }
        val scheduler = Scheduler(config, backgroundScope, clock)
        val initial = JobExecution(jobId = "idempotency-job", scheduledAt = Instant.EPOCH, correlationId = "corr-123")
        store.saveExecution(initial)

        scheduler.pollAndExecute()
        runCurrent()
        assertEquals(listOf(Triple(initial.id, 0, "corr-123")), seen)

        advanceTimeBy(1500)
        runCurrent()
        scheduler.pollAndExecute()
        runCurrent()
        assertEquals(2, seen.size)
        assertNotEquals(initial.id, seen[1].first, "Retry creates a new execution row with its own executionId")
        assertEquals(1, seen[1].second, "Retry must increment attempt")
        assertEquals("corr-123", seen[1].third, "Retry must preserve correlationId across attempts")

        scheduler.trigger("idempotency-job")
        scheduler.pollAndExecute()
        runCurrent()
        assertEquals(3, seen.size)
        assertNotEquals(initial.id, seen[2].first, "Manual trigger must allocate a fresh executionId")
        assertNotEquals(seen[1].first, seen[2].first)
    }

    @Test
    fun `blocking handler dispatched to IO does not prevent sibling job from executing`() = runBlocking {
        val store = MockJobStore()
        val blockingEntered = CompletableDeferred<Unit>()
        val releaseBlocker = CompletableDeferred<Unit>()
        val siblingFinished = CompletableDeferred<Unit>()
        val workerScope = CoroutineScope(Dispatchers.Default + SupervisorJob())
        val config = KhronaConfig().apply {
            this.store = store
            maxConcurrentExecutions = 4
            job("blocker") {
                once()
                execute {
                    withContext(Dispatchers.IO) {
                        blockingEntered.complete(Unit)
                        releaseBlocker.await()
                    }
                }
            }
            job("fast-sibling") {
                once()
                execute { siblingFinished.complete(Unit) }
            }
        }
        config.jobs.forEach { store.saveJob(it) }
        store.saveExecution(JobExecution(jobId = "blocker", scheduledAt = Instant.EPOCH))
        store.saveExecution(JobExecution(jobId = "fast-sibling", scheduledAt = Instant.EPOCH))
        val scheduler = Scheduler(config, workerScope)
        try {
            scheduler.pollAndExecute()
            withTimeout(2000) {
                blockingEntered.await()
                siblingFinished.await()
            }
        } finally {
            releaseBlocker.complete(Unit)
            scheduler.stop()
            workerScope.cancel()
        }
    }
}
