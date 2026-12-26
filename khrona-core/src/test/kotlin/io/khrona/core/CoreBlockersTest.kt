package io.khrona.core

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

@OptIn(ExperimentalCoroutinesApi::class)
class CoreBlockersTest {

    @Test
    fun `sub-second IntervalTrigger continues recurring without deterministic ID collision`() = runTest {
        val clock = SchedulerTest.TestClock(testScheduler)
        val store = MockJobStore(clock)
        val runs = AtomicInteger(0)

        val config = KhronaConfig().apply {
            this.store = store
            this.pollingInterval = Duration.ofMillis(100)
            job("sub-second-job") {
                every(Duration.ofMillis(500))
                execute {
                    runs.incrementAndGet()
                }
            }
        }

        val scheduler = Scheduler(config, backgroundScope, clock)
        scheduler.start()

        advanceTimeBy(3000)
        runCurrent()

        assertTrue(runs.get() >= 3, "Expected sub-second IntervalTrigger to run at least 3 times, got ${runs.get()}")
        scheduler.stop()
    }

    @Test
    fun `sub-second IntervalTrigger preserves precision on misfire IGNORE`() = runTest {
        val clock = SchedulerTest.TestClock(testScheduler)
        val store = MockJobStore(clock)

        val config = KhronaConfig().apply {
            this.store = store
            this.pollingInterval = Duration.ofMillis(100)
            this.misfireThreshold = Duration.ofMillis(200)
            job("sub-second-misfire") {
                every(Duration.ofMillis(500))
                misfirePolicy = MisfirePolicy.IGNORE
                execute {}
            }
        }

        val scheduler = Scheduler(config, backgroundScope, clock)
        val initialTime = Instant.now(clock)
        val oldExecution = JobExecution(
            id = java.util.UUID.nameUUIDFromBytes("sub-second-misfire:$initialTime".toByteArray()),
            jobId = "sub-second-misfire",
            scheduledAt = initialTime.minusSeconds(2)
        )
        store.registerJobDefinition(config.jobs.first())
        store.seedInitialExecution(oldExecution)

        scheduler.pollAndExecute()
        runCurrent()

        val nextExec = store.executions.values.firstOrNull {
            it.jobId == "sub-second-misfire" && it.status == ExecutionStatus.PENDING
        }
        assertTrue(nextExec != null, "Expected a next PENDING execution after sub-second misfire IGNORE")
        assertTrue(
            nextExec!!.scheduledAt.nano != 0 || Duration.between(initialTime, nextExec.scheduledAt) == Duration.ofMillis(500),
            "Expected next scheduledAt to preserve sub-second offset, got ${nextExec.scheduledAt}"
        )
    }

    @Test
    fun `concurrent start calls launch only a single polling loop`() = runBlocking {
        val registerCalls = AtomicInteger(0)
        val baseStore = MockJobStore()
        val slowStore = object : JobStore by baseStore {
            override suspend fun registerJobDefinition(job: JobDefinition): JobDefinition {
                registerCalls.incrementAndGet()
                delay(150)
                return baseStore.registerJobDefinition(job)
            }
        }

        val config = KhronaConfig().apply {
            store = slowStore
            pollingInterval = Duration.ofSeconds(10)
            job("single-loop-job") {
                every(Duration.ofSeconds(10))
                execute {}
            }
        }

        val schedulerScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val scheduler = Scheduler(config, schedulerScope)
        try {
            val callers = (1..8).map {
                async(Dispatchers.Default) {
                    scheduler.start()
                }
            }
            callers.awaitAll()
            delay(300)
            assertEquals(1, registerCalls.get(), "Expected exactly 1 polling loop to start under concurrent start() calls")
        } finally {
            scheduler.stop()
            schedulerScope.cancel()
        }
    }

    @Test
    fun `stop releases active claims even when scheduler scope is already cancelled`() = runBlocking {
        val store = MockJobStore()
        val handlerStarted = CountDownLatch(1)
        val handlerCancelled = CountDownLatch(1)

        val config = KhronaConfig().apply {
            this.store = store
            this.pollingInterval = Duration.ofMillis(50)
            this.shutdownTimeout = Duration.ofMillis(300)
            job("long-job") {
                once()
                execute {
                    handlerStarted.countDown()
                    try {
                        delay(10_000)
                    } catch (e: CancellationException) {
                        handlerCancelled.countDown()
                        throw e
                    }
                }
            }
        }

        val appScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val scheduler = Scheduler(config, appScope)
        scheduler.start()

        assertTrue(handlerStarted.await(5, TimeUnit.SECONDS), "Handler should have started")
        // Simulate Ktor Application pipeline cancelling before/during scheduler.stop()
        appScope.cancel()
        scheduler.stop()

        val execution = store.executions.values.first { it.jobId == "long-job" }
        assertEquals(
            ExecutionStatus.PENDING,
            execution.status,
            "Active claim must be released back to PENDING even if scheduler's CoroutineScope is cancelled"
        )
    }

    @Test
    fun `stop releases active claims when cancelled handler exits before stop runs`() = runBlocking {
        val store = MockJobStore()
        val handlerStarted = CountDownLatch(1)
        val handlerExited = CountDownLatch(1)

        val config = KhronaConfig().apply {
            this.store = store
            this.pollingInterval = Duration.ofMillis(50)
            this.shutdownTimeout = Duration.ofSeconds(2)
            job("raced-cancel-job") {
                once()
                execute {
                    handlerStarted.countDown()
                    try {
                        delay(10_000)
                    } finally {
                        handlerExited.countDown()
                    }
                }
            }
        }

        val appScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val scheduler = Scheduler(config, appScope)
        scheduler.start()

        assertTrue(handlerStarted.await(5, TimeUnit.SECONDS), "Handler should have started")
        appScope.cancel()
        assertTrue(handlerExited.await(5, TimeUnit.SECONDS), "Handler should have exited after scope cancellation")
        // Give the execution wrapper coroutine's finally block time to remove from activeJobs/activeClaims.
        delay(50)
        scheduler.stop()

        val execution = store.executions.values.first { it.jobId == "raced-cancel-job" }
        assertEquals(
            ExecutionStatus.PENDING,
            execution.status,
            "Claim must be released to PENDING even when the cancelled handler already exited before stop()"
        )
    }

    @Test
    fun `KhronaConfig validate rejects non-positive pollingInterval and negative misfireThreshold or shutdownTimeout`() {
        val zeroPolling = KhronaConfig().apply { pollingInterval = Duration.ZERO }
        assertThrows(IllegalArgumentException::class.java) { zeroPolling.validate() }

        val negPolling = KhronaConfig().apply { pollingInterval = Duration.ofMillis(-1) }
        assertThrows(IllegalArgumentException::class.java) { negPolling.validate() }

        val negMisfire = KhronaConfig().apply { misfireThreshold = Duration.ofMillis(-1) }
        assertThrows(IllegalArgumentException::class.java) { negMisfire.validate() }

        val negShutdown = KhronaConfig().apply { shutdownTimeout = Duration.ofMillis(-1) }
        assertThrows(IllegalArgumentException::class.java) { negShutdown.validate() }

        // Zero misfireThreshold and shutdownTimeout are valid
        val validZero = KhronaConfig().apply {
            misfireThreshold = Duration.ZERO
            shutdownTimeout = Duration.ZERO
        }
        validZero.validate()
    }
}
