package io.khrona.core

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.time.Duration
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger

class IdempotencyKeyTest {
    private class RecordingObserver : KhronaObserver {
        val scheduledCount = AtomicInteger(0)
        override fun onExecutionScheduled(jobId: String, reason: ScheduleReason) {
            if (reason == ScheduleReason.MANUAL_TRIGGER) {
                scheduledCount.incrementAndGet()
            }
        }
    }

    @Test
    fun `trigger with same idempotencyKey enqueues only once and preserves first payload`() = runBlocking {
        val store = MockJobStore()
        val observer = RecordingObserver()
        val scope = CoroutineScope(Dispatchers.Default + SupervisorJob())
        val scheduler = Scheduler(
            KhronaConfig().apply {
                this.store = store
                this.observer = observer
                pollingInterval = Duration.ofSeconds(60)
            },
            scope
        )
        try {
            val job = JobBuilder("webhook-job").apply {
                once()
                execute {}
            }.build()
            scheduler.registerJob(job)
            val seededIds = store.listExecutions(JobExecutionQuery(jobId = job.id)).map { it.id }.toSet()

            scheduler.trigger(job.id, payload = "first", idempotencyKey = "req-123")
            scheduler.trigger(job.id, payload = "second", idempotencyKey = "req-123")

            val manualExecutions = store.listExecutions(JobExecutionQuery(jobId = job.id))
                .filterNot { it.id in seededIds }
            assertEquals(1, manualExecutions.size)
            assertEquals("first", store.getExecution(manualExecutions.single().id)?.payload)
            assertEquals(1, observer.scheduledCount.get())
        } finally {
            scope.cancel()
        }
    }

    @Test
    fun `trigger with different idempotencyKeys or null key creates distinct executions`() = runBlocking {
        val store = MockJobStore()
        val scope = CoroutineScope(Dispatchers.Default + SupervisorJob())
        val scheduler = Scheduler(
            KhronaConfig().apply {
                this.store = store
                pollingInterval = Duration.ofSeconds(60)
            },
            scope
        )
        try {
            val job = JobBuilder("order-job").apply {
                once()
                execute {}
            }.build()
            scheduler.registerJob(job)
            val seededIds = store.listExecutions(JobExecutionQuery(jobId = job.id)).map { it.id }.toSet()

            scheduler.trigger(job.id, payload = "a", idempotencyKey = "key-1")
            scheduler.trigger(job.id, payload = "b", idempotencyKey = "key-2")
            scheduler.trigger(job.id, payload = "c", idempotencyKey = null)
            scheduler.trigger(job.id, payload = "d", idempotencyKey = null)

            val manualExecutions = store.listExecutions(JobExecutionQuery(jobId = job.id))
                .filterNot { it.id in seededIds }
            assertEquals(4, manualExecutions.size)
        } finally {
            scope.cancel()
        }
    }

    @Test
    fun `same idempotencyKey is scoped per jobId`() = runBlocking {
        val store = MockJobStore()
        val scope = CoroutineScope(Dispatchers.Default + SupervisorJob())
        val scheduler = Scheduler(
            KhronaConfig().apply {
                this.store = store
                pollingInterval = Duration.ofSeconds(60)
            },
            scope
        )
        try {
            val jobA = JobBuilder("job-a").apply { once(); execute {} }.build()
            val jobB = JobBuilder("job-b").apply { once(); execute {} }.build()
            scheduler.registerJob(jobA)
            scheduler.registerJob(jobB)

            val resA = scheduler.startJob(jobA.id, payload = "a", idempotencyKey = "shared-key")
            val resB = scheduler.startJob(jobB.id, payload = "b", idempotencyKey = "shared-key")

            assertTrue(resA.success)
            assertTrue(resB.success)
            assertNotEquals(resA.affectedExecutionIds.single(), resB.affectedExecutionIds.single())
        } finally {
            scope.cancel()
        }
    }

    @Test
    fun `startJob with duplicate idempotencyKey returns same executionId and explains dedup`() = runBlocking {
        val store = MockJobStore()
        val scope = CoroutineScope(Dispatchers.Default + SupervisorJob())
        val scheduler = Scheduler(
            KhronaConfig().apply {
                this.store = store
                pollingInterval = Duration.ofSeconds(60)
            },
            scope
        )
        try {
            val job = JobBuilder("billing-job").apply { once(); execute {} }.build()
            scheduler.registerJob(job)

            val first = scheduler.startJob(job.id, payload = "initial", idempotencyKey = "inv-42")
            val second = scheduler.startJob(job.id, payload = "duplicate", idempotencyKey = "inv-42")

            assertTrue(first.success)
            assertTrue(second.success)
            assertEquals(first.affectedExecutionIds, second.affectedExecutionIds)
            assertNull(first.reason)
            assertNotNull(second.reason)
            assertTrue(second.reason!!.contains("Duplicate idempotencyKey"))
            assertEquals("initial", store.getExecution(first.affectedExecutionIds.single())?.payload)
        } finally {
            scope.cancel()
        }
    }

    @Test
    fun `blank idempotencyKey is rejected`() = runBlocking {
        val store = MockJobStore()
        val scope = CoroutineScope(Dispatchers.Default + SupervisorJob())
        val scheduler = Scheduler(
            KhronaConfig().apply {
                this.store = store
                pollingInterval = Duration.ofSeconds(60)
            },
            scope
        )
        try {
            val job = JobBuilder("reject-job").apply { once(); execute {} }.build()
            scheduler.registerJob(job)

            assertThrows<IllegalArgumentException> {
                scheduler.trigger(job.id, idempotencyKey = "   ")
            }
            assertThrows<IllegalArgumentException> {
                scheduler.startJob(job.id, idempotencyKey = "")
            }
        } finally {
            scope.cancel()
        }
    }

    @Test
    fun `idempotent trigger ignores duplicate even after execution already completed`() = runBlocking {
        val store = MockJobStore()
        val scope = CoroutineScope(Dispatchers.Default + SupervisorJob())
        val scheduler = Scheduler(
            KhronaConfig().apply {
                this.store = store
                pollingInterval = Duration.ofSeconds(60)
            },
            scope
        )
        try {
            val job = JobBuilder("done-job").apply { once(); execute {} }.build()
            scheduler.registerJob(job)

            val first = scheduler.startJob(job.id, payload = "done-payload", idempotencyKey = "done-1")
            val executionId: UUID = first.affectedExecutionIds.single()
            assertTrue(store.updateExecutionStatus(executionId, ExecutionStatus.SUCCESS))

            val second = scheduler.startJob(job.id, payload = "retry-payload", idempotencyKey = "done-1")
            assertEquals(listOf(executionId), second.affectedExecutionIds)
            assertEquals(ExecutionStatus.SUCCESS, store.getExecution(executionId)?.status)
            assertEquals("done-payload", store.getExecution(executionId)?.payload)
        } finally {
            scope.cancel()
        }
    }
}
