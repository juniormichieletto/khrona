@file:OptIn(ExperimentalCoroutinesApi::class)

package io.khrona.core

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.TestCoroutineScheduler
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlinx.serialization.modules.SerializersModule
import kotlinx.serialization.modules.polymorphic
import kotlinx.serialization.modules.subclass
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.ZoneId
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

class OpsDlqAndReconciliationTest {

    private class TestClock(
        private val scheduler: TestCoroutineScheduler,
        private val base: Instant = Instant.parse("2030-05-01T12:00:00Z")
    ) : Clock() {
        override fun getZone(): ZoneId = ZoneId.of("UTC")
        override fun withZone(zone: ZoneId?): Clock = this
        override fun instant(): Instant = base.plusMillis(scheduler.currentTime)
    }

    private val json = Json {
        ignoreUnknownKeys = true
        serializersModule = SerializersModule {
            polymorphic(Trigger::class) {
                subclass(IntervalTrigger::class)
                subclass(CronTrigger::class)
                subclass(OneTimeTrigger::class)
            }
        }
    }

    @Test
    fun `JobDefinition deserializes legacy JSON without tombstoned fields and round-trips tombstoned metadata`() {
        val legacyJson = """{"id":"legacy-op-job","trigger":{"type":"once","executionTime":"2030-01-01T00:00:00Z"}}"""
        val decoded = json.decodeFromString(JobDefinition.serializer(), legacyJson)
        assertFalse(decoded.tombstoned)
        assertNull(decoded.tombstonedAt)

        val ts = Instant.parse("2030-05-01T12:34:56Z")
        val tombstoned = decoded.copy(tombstoned = true, tombstonedAt = ts)
        val roundTripped = json.decodeFromString(JobDefinition.serializer(), json.encodeToString(tombstoned))
        assertTrue(roundTripped.tombstoned)
        assertEquals(ts, roundTripped.tombstonedAt)
    }

    @Test
    fun `DLQ inspection methods filter count and retrieve DEAD_LETTERED executions`() = runTest {
        val clock = TestClock(testScheduler)
        val store = MockJobStore(clock)
        val base = Instant.now(clock)

        val dlqOld = JobExecution(
            jobId = "job-alpha",
            scheduledAt = base.minusSeconds(120),
            status = ExecutionStatus.DEAD_LETTERED,
            error = "IllegalStateException: old"
        )
        val dlqNew = JobExecution(
            jobId = "job-alpha",
            scheduledAt = base.minusSeconds(30),
            status = ExecutionStatus.DEAD_LETTERED,
            error = "IllegalStateException: new"
        )
        val dlqBeta = JobExecution(
            jobId = "job-beta",
            scheduledAt = base.minusSeconds(60),
            status = ExecutionStatus.DEAD_LETTERED,
            error = "RuntimeException: beta"
        )
        val successAlpha = JobExecution(
            jobId = "job-alpha",
            scheduledAt = base.minusSeconds(10),
            status = ExecutionStatus.SUCCESS
        )
        val replayedAlpha = JobExecution(
            jobId = "job-alpha",
            scheduledAt = base.minusSeconds(200),
            status = ExecutionStatus.REPLAYED
        )

        listOf(dlqOld, dlqNew, dlqBeta, successAlpha, replayedAlpha).forEach { store.saveExecution(it) }

        val scheduler = Scheduler(
            KhronaConfig().apply {
                this.store = store
            },
            backgroundScope,
            clock
        )

        assertEquals(3L, scheduler.countDeadLetters())
        assertEquals(2L, scheduler.countDeadLetters("job-alpha"))
        assertEquals(1L, scheduler.countDeadLetters("job-beta"))
        assertEquals(0L, scheduler.countDeadLetters("job-missing"))

        assertEquals(listOf(dlqNew.id, dlqBeta.id, dlqOld.id), scheduler.listDeadLetters().map { it.id })
        assertEquals(listOf(dlqNew.id), scheduler.listDeadLetters(jobId = "job-alpha", limit = 1).map { it.id })
        assertEquals(
            listOf(dlqBeta.id),
            scheduler.listDeadLetters(
                scheduledFrom = base.minusSeconds(90),
                scheduledUntil = base.minusSeconds(40)
            ).map { it.id }
        )

        assertEquals(dlqNew.id, scheduler.getDeadLetter(dlqNew.id)?.id)
        assertNull(scheduler.getDeadLetter(successAlpha.id))
        assertNull(scheduler.getDeadLetter(replayedAlpha.id))
        assertNull(scheduler.getDeadLetter(UUID.randomUUID()))
    }

    @Test
    fun `replayDeadLetter creates new PENDING execution transitions original to REPLAYED with audit trail and runs handler`() = runTest {
        val clock = TestClock(testScheduler)
        val store = MockJobStore(clock)
        val shouldFail = AtomicBoolean(true)
        val observedContexts = CopyOnWriteArrayList<ExecutionContext>()
        val scheduledSignals = CopyOnWriteArrayList<Pair<String, ScheduleReason>>()
        val replayedSignals = CopyOnWriteArrayList<Triple<String, UUID, UUID>>()

        val observer = object : KhronaObserver {
            override fun onExecutionScheduled(jobId: String, reason: ScheduleReason) {
                scheduledSignals.add(jobId to reason)
            }

            override fun onDeadLetterReplayed(
                jobId: String,
                sourceExecutionId: UUID,
                replayedExecutionId: UUID,
                actor: String?,
                reason: String?
            ) {
                assertEquals("alice", actor)
                assertEquals("hotfix deployed", reason)
                replayedSignals.add(Triple(jobId, sourceExecutionId, replayedExecutionId))
            }
        }

        val config = KhronaConfig().apply {
            this.store = store
            addObserver(observer)
            job("replay-job") {
                at(Instant.now(clock).plusSeconds(3600))
                retry {
                    maxAttempts = 2
                    initialDelay(Duration.ofSeconds(1))
                    maxDelay(Duration.ofSeconds(5))
                    jitter = 0.0
                }
                execute {
                    observedContexts.add(this)
                    if (shouldFail.get()) {
                        throw IllegalStateException("downstream outage")
                    }
                }
            }
        }

        val scheduler = Scheduler(config, backgroundScope, clock)
        config.jobs.forEach { store.saveJob(it) }

        val started = scheduler.startJob("replay-job", payload = mapOf("invoiceId" to "inv-42"))
        assertTrue(started.success)
        val originalId = started.affectedExecutionIds.single()
        val originalCorrelationId = store.getExecution(originalId)!!.correlationId!!

        // Attempt 0 fails -> schedules retry (attempt 1)
        scheduler.pollAndExecute()
        runCurrent()
        assertEquals(ExecutionStatus.FAILED, store.getExecution(originalId)?.status)

        // Advance past retry delay -> attempt 1 fails -> DEAD_LETTERED
        advanceTimeBy(5_000)
        scheduler.pollAndExecute()
        runCurrent()

        val dlqEntry = scheduler.listDeadLetters("replay-job").single()
        val dlqId = dlqEntry.id
        assertEquals(ExecutionStatus.DEAD_LETTERED, dlqEntry.status)
        assertEquals(1, dlqEntry.attempt)
        assertEquals(1L, scheduler.countDeadLetters("replay-job"))

        // Fix bug and replay with audit metadata
        shouldFail.set(false)
        val replayResult = scheduler.replayDeadLetter(
            executionId = dlqId,
            actor = " alice ",
            reason = " hotfix deployed "
        )
        assertTrue(replayResult.success)
        val replayedId = replayResult.replayedExecutionId!!
        assertNotEquals(dlqId, replayedId)
        assertEquals(dlqId, replayResult.sourceExecutionId)
        assertEquals("replay-job", replayResult.jobId)
        assertEquals(originalCorrelationId, replayResult.correlationId)
        assertEquals("alice", replayResult.actor)
        assertEquals("hotfix deployed", replayResult.auditReason)
        assertNotNull(replayResult.replayedAt)
        assertNull(replayResult.reason)

        val updatedSource = store.getExecution(dlqId)!!
        assertEquals(ExecutionStatus.REPLAYED, updatedSource.status)
        assertNotNull(updatedSource.completedAt)
        val updatedError = updatedSource.error!!
        assertTrue(updatedError.contains("IllegalStateException: downstream outage"))
        assertTrue(updatedError.contains("replayedAs=$replayedId"))
        assertTrue(updatedError.contains("actor=alice"))
        assertTrue(updatedError.contains("reason=hotfix deployed"))

        val pendingReplay = store.getExecution(replayedId)!!
        assertEquals(ExecutionStatus.PENDING, pendingReplay.status)
        assertEquals(0, pendingReplay.attempt)
        assertEquals(mapOf("invoiceId" to "inv-42"), pendingReplay.payload)
        assertEquals(originalCorrelationId, pendingReplay.correlationId)
        assertEquals(0L, scheduler.countDeadLetters("replay-job"))

        assertTrue((("replay-job" to ScheduleReason.DEAD_LETTER_REPLAY) in scheduledSignals))
        assertEquals(listOf(Triple("replay-job", dlqId, replayedId)), replayedSignals)

        // Replaying again rejects duplicate replay
        val duplicate = scheduler.replayDeadLetter(dlqId)
        assertFalse(duplicate.success)
        assertTrue(duplicate.reason!!.contains("REPLAYED"))

        // Poll executes the replayed execution and succeeds
        scheduler.pollAndExecute()
        runCurrent()
        assertEquals(ExecutionStatus.SUCCESS, store.getExecution(replayedId)?.status)
        assertEquals(ExecutionStatus.REPLAYED, store.getExecution(dlqId)?.status)
        val lastContext = observedContexts.last()
        assertEquals(replayedId, lastContext.executionId)
        assertEquals(0, lastContext.attempt)
        assertEquals(originalCorrelationId, lastContext.correlationId)
    }

    @Test
    fun `replayDeadLetter validates rejections paused jobs concurrent races and audit error formatting`() = runTest {
        val clock = TestClock(testScheduler)
        val store = MockJobStore(clock)
        val replayedPausedRuns = AtomicInteger(0)

        val config = KhronaConfig().apply {
            this.store = store
            job("paused-dlq-job") {
                at(Instant.now(clock).plusSeconds(3600))
                paused = true
                execute { replayedPausedRuns.incrementAndGet() }
            }
            job("tombstoned-dlq-job") {
                at(Instant.now(clock).plusSeconds(3600))
                execute {}
            }
        }
        config.jobs.forEach { store.saveJob(it) }
        val scheduler = Scheduler(config, backgroundScope, clock)

        // Unknown execution
        val missingExec = scheduler.replayDeadLetter(UUID.randomUUID())
        assertFalse(missingExec.success)
        assertTrue(missingExec.reason!!.contains("not found"))

        // Non-DEAD_LETTERED execution (scheduled in the future so later resume poll only runs the replayed DLQ item)
        val pendingExec = JobExecution(
            jobId = "paused-dlq-job",
            scheduledAt = Instant.now(clock).plusSeconds(600),
            status = ExecutionStatus.PENDING
        )
        store.saveExecution(pendingExec)
        val wrongStatus = scheduler.replayDeadLetter(pendingExec.id)
        assertFalse(wrongStatus.success)
        assertEquals("paused-dlq-job", wrongStatus.jobId)
        assertTrue(wrongStatus.reason!!.contains("not DEAD_LETTERED"))

        // Orphaned job definition
        val missingJobDlq = JobExecution(jobId = "no-such-job", scheduledAt = Instant.now(clock), status = ExecutionStatus.DEAD_LETTERED)
        store.saveExecution(missingJobDlq)
        val missingJobRes = scheduler.replayDeadLetter(missingJobDlq.id)
        assertFalse(missingJobRes.success)
        assertTrue(missingJobRes.reason!!.contains("not found"))

        // Tombstoned job
        assertTrue(scheduler.tombstoneJob("tombstoned-dlq-job", reason = "retired").success)
        val tombstonedDlq = JobExecution(jobId = "tombstoned-dlq-job", scheduledAt = Instant.now(clock), status = ExecutionStatus.DEAD_LETTERED)
        store.saveExecution(tombstonedDlq)
        val tombstonedRes = scheduler.replayDeadLetter(tombstonedDlq.id)
        assertFalse(tombstonedRes.success)
        assertTrue(tombstonedRes.reason!!.contains("tombstoned"))
        assertEquals(ExecutionStatus.DEAD_LETTERED, store.getExecution(tombstonedDlq.id)?.status)

        // Paused job allows replay cleanly while holding execution PENDING until resume
        val pausedDlq = JobExecution(
            jobId = "paused-dlq-job",
            scheduledAt = Instant.now(clock).minusSeconds(10),
            status = ExecutionStatus.DEAD_LETTERED,
            error = "   "
        )
        store.saveExecution(pausedDlq)
        val pausedReplay = scheduler.replayDeadLetter(pausedDlq.id, actor = "  ", reason = null)
        assertTrue(pausedReplay.success)
        assertNull(pausedReplay.actor)
        assertNull(pausedReplay.auditReason)
        assertTrue(pausedReplay.reason!!.contains("paused"))
        val pausedAuditErr = store.getExecution(pausedDlq.id)?.error!!
        assertFalse(pausedAuditErr.contains(" | "))
        assertFalse(pausedAuditErr.contains("actor="))
        assertFalse(pausedAuditErr.contains("reason="))

        scheduler.pollAndExecute()
        runCurrent()
        assertEquals(0, replayedPausedRuns.get())
        val pausedReplayId = pausedReplay.replayedExecutionId!!
        assertEquals(ExecutionStatus.PENDING, store.getExecution(pausedReplayId)?.status)

        assertTrue(scheduler.resumeJob("paused-dlq-job").success)
        scheduler.pollAndExecute()
        runCurrent()
        assertEquals(1, replayedPausedRuns.get())
        assertEquals(ExecutionStatus.SUCCESS, store.getExecution(pausedReplayId)?.status)

        // Store-level race returning false
        val racingStore = object : JobStore by store {
            override suspend fun replayDeadLetterExecution(
                deadLetterId: UUID,
                replayExecution: JobExecution,
                auditError: String?
            ): Boolean = false
        }
        val racingScheduler = Scheduler(KhronaConfig().apply { this.store = racingStore }, backgroundScope, clock)
        val raceDlq = JobExecution(jobId = "paused-dlq-job", scheduledAt = Instant.now(clock), status = ExecutionStatus.DEAD_LETTERED)
        store.saveExecution(raceDlq)
        val raceRes = racingScheduler.replayDeadLetter(raceDlq.id)
        assertFalse(raceRes.success)
        assertTrue(raceRes.reason!!.contains("could not be replayed"))

        // Null correlationId falls back to source execution ID
        val nullCorrDlq = JobExecution(
            jobId = "paused-dlq-job",
            scheduledAt = Instant.now(clock).minusSeconds(1),
            status = ExecutionStatus.DEAD_LETTERED,
            correlationId = null
        )
        store.saveExecution(nullCorrDlq)
        val nullCorrRes = scheduler.replayDeadLetter(nullCorrDlq.id)
        assertTrue(nullCorrRes.success)
        assertEquals(nullCorrDlq.id.toString(), nullCorrRes.correlationId)

        // Audit error formatting helper cases
        val formattedWithNullOriginal = formatDeadLetterReplayAuditError(null, raceDlq.id, Instant.EPOCH, null, null)
        assertEquals("[replayed: replayedAs=${raceDlq.id}, replayedAt=${Instant.EPOCH}]", formattedWithNullOriginal)
    }

    @Test
    fun `replayDeadLetters replays bounded batches per job and globally idempotently`() = runTest {
        val clock = TestClock(testScheduler)
        val store = MockJobStore(clock)
        val base = Instant.now(clock)

        val scheduler = Scheduler(
            KhronaConfig().apply {
                this.store = store
                job("batch-a") { every(Duration.ofMinutes(1)); execute {} }
                job("batch-b") { every(Duration.ofMinutes(1)); execute {} }
            },
            backgroundScope,
            clock
        )
        scheduler.config.jobs.forEach { store.saveJob(it) }

        val aOlder = JobExecution(jobId = "batch-a", scheduledAt = base.minusSeconds(20), status = ExecutionStatus.DEAD_LETTERED)
        val aNewer = JobExecution(jobId = "batch-a", scheduledAt = base.minusSeconds(5), status = ExecutionStatus.DEAD_LETTERED)
        val bOnly = JobExecution(jobId = "batch-b", scheduledAt = base.minusSeconds(10), status = ExecutionStatus.DEAD_LETTERED)
        listOf(aOlder, aNewer, bOnly).forEach { store.saveExecution(it) }

        val firstBatchA = scheduler.replayDeadLetters(jobId = "batch-a", limit = 1, actor = "ops", reason = "first")
        assertEquals(1, firstBatchA.replayedCount)
        assertEquals(0, firstBatchA.failedCount)
        assertEquals(ExecutionStatus.REPLAYED, store.getExecution(aNewer.id)?.status)
        assertEquals(ExecutionStatus.DEAD_LETTERED, store.getExecution(aOlder.id)?.status)
        assertEquals(1, firstBatchA.replayedExecutionIds.size)

        val secondBatchA = scheduler.replayDeadLetters(jobId = "batch-a", limit = 10)
        assertEquals(1, secondBatchA.replayedCount)
        assertEquals(ExecutionStatus.REPLAYED, store.getExecution(aOlder.id)?.status)

        val emptyBatchA = scheduler.replayDeadLetters(jobId = "batch-a")
        assertEquals(0, emptyBatchA.replayedCount)
        assertTrue(emptyBatchA.results.isEmpty())

        val globalBatch = scheduler.replayDeadLetters(actor = "ops")
        assertEquals(1, globalBatch.replayedCount)
        assertEquals(ExecutionStatus.REPLAYED, store.getExecution(bOnly.id)?.status)
        assertEquals(0L, scheduler.countDeadLetters())
    }

    @Test
    fun `listUnregisteredJobs tombstoneJob restoreJob and purgeTombstonedJob manage removed handlers cleanly`() = runTest {
        val clock = TestClock(testScheduler)
        val store = MockJobStore(clock)
        val tombstonedSignals = CopyOnWriteArrayList<Triple<String, Int, String?>>()

        val config = KhronaConfig().apply {
            this.store = store
            addObserver(object : KhronaObserver {
                override fun onJobTombstoned(jobId: String, cancelledPendingCount: Int, reason: String?) {
                    tombstonedSignals.add(Triple(jobId, cancelledPendingCount, reason))
                }
            })
            job("active-local-job") {
                every(Duration.ofMinutes(1))
                execute {}
            }
        }
        config.jobs.forEach { store.saveJob(it) }

        val unregB = JobDefinition(id = "unreg-b", trigger = IntervalTrigger(Duration.ofMinutes(5)))
        val unregA = JobDefinition(id = "unreg-a", trigger = OneTimeTrigger(Instant.EPOCH))
        val alreadyTomb = JobDefinition(
            id = "unreg-z-tomb",
            trigger = OneTimeTrigger(Instant.EPOCH),
            tombstoned = true,
            tombstonedAt = Instant.now(clock).minusSeconds(100)
        )
        listOf(unregB, unregA, alreadyTomb).forEach { store.saveJob(it) }

        val pendingA1 = JobExecution(jobId = "unreg-a", scheduledAt = Instant.now(clock), status = ExecutionStatus.PENDING)
        val pendingA2 = JobExecution(jobId = "unreg-a", scheduledAt = Instant.now(clock).plusSeconds(1), status = ExecutionStatus.PENDING)
        val claimedA = JobExecution(jobId = "unreg-a", scheduledAt = Instant.now(clock).minusSeconds(5), status = ExecutionStatus.CLAIMED, workerId = "other")
        val dlqA = JobExecution(jobId = "unreg-a", scheduledAt = Instant.now(clock).minusSeconds(10), status = ExecutionStatus.DEAD_LETTERED)
        val pendingZ = JobExecution(jobId = "unreg-z-tomb", scheduledAt = Instant.now(clock), status = ExecutionStatus.PENDING)
        listOf(pendingA1, pendingA2, claimedA, dlqA, pendingZ).forEach { store.saveExecution(it) }

        val scheduler = Scheduler(config, backgroundScope, clock)

        val visibleUnreg = scheduler.listUnregisteredJobs()
        assertEquals(listOf("unreg-a", "unreg-b"), visibleUnreg.map { it.jobId })
        val itemA = visibleUnreg[0]
        assertEquals(2L, itemA.pendingExecutions)
        assertEquals(1L, itemA.activeExecutions)
        assertEquals(1L, itemA.deadLetterExecutions)
        assertFalse(itemA.paused)
        assertFalse(itemA.tombstoned)
        assertNull(itemA.tombstonedAt)

        val withTombstoned = scheduler.listUnregisteredJobs(includeTombstoned = true)
        assertEquals(listOf("unreg-a", "unreg-b", "unreg-z-tomb"), withTombstoned.map { it.jobId })
        assertTrue(withTombstoned.last().tombstoned)
        assertNotNull(withTombstoned.last().tombstonedAt)

        // Unknown job rejections
        assertFalse(scheduler.tombstoneJob("missing").success)
        assertFalse(scheduler.restoreJob("missing").success)
        assertFalse(scheduler.purgeTombstonedJob("missing").success)

        // Tombstone unreg-b without cancelling pending executions
        val pendingB = JobExecution(jobId = "unreg-b", scheduledAt = Instant.now(clock), status = ExecutionStatus.PENDING)
        store.saveExecution(pendingB)
        assertTrue(scheduler.tombstoneJob("unreg-b", cancelPendingExecutions = false, reason = " ").success)
        assertEquals(ExecutionStatus.PENDING, store.getExecution(pendingB.id)?.status)
        // Second call cancelling remaining pending succeeds and cancels it
        val cancelLater = scheduler.tombstoneJob("unreg-b", cancelPendingExecutions = true, reason = "cleanup")
        assertTrue(cancelLater.success)
        assertEquals(listOf(pendingB.id), cancelLater.affectedExecutionIds)
        assertEquals(ExecutionStatus.CANCELLED, store.getExecution(pendingB.id)?.status)
        assertEquals("Job 'unreg-b' tombstoned: cleanup", store.getExecution(pendingB.id)?.error)

        // Tombstone unreg-a cancels PENDING only
        val tombA = scheduler.tombstoneJob("unreg-a", cancelPendingExecutions = true, reason = "removed in v2")
        assertTrue(tombA.success)
        assertEquals(setOf(pendingA1.id, pendingA2.id), tombA.affectedExecutionIds.toSet())
        assertEquals(ExecutionStatus.CANCELLED, store.getExecution(pendingA1.id)?.status)
        assertEquals(ExecutionStatus.CANCELLED, store.getExecution(pendingA2.id)?.status)
        assertEquals(ExecutionStatus.CLAIMED, store.getExecution(claimedA.id)?.status)
        assertEquals(ExecutionStatus.DEAD_LETTERED, store.getExecution(dlqA.id)?.status)
        assertTrue(scheduler.getJobOverview("unreg-a")!!.tombstoned)

        // Idempotent tombstone when no pending remain
        val alreadyRes = scheduler.tombstoneJob("unreg-a")
        assertTrue(alreadyRes.success)
        assertTrue(alreadyRes.reason!!.contains("already tombstoned"))
        assertTrue(alreadyRes.affectedExecutionIds.isEmpty())

        assertTrue(tombstonedSignals.any { it.first == "unreg-a" && it.second == 2 && it.third == "removed in v2" })

        // Purge validation
        assertTrue(scheduler.restoreJob("unreg-b").success)
        val restoreAgain = scheduler.restoreJob("unreg-b")
        assertTrue(restoreAgain.success)
        assertTrue(restoreAgain.reason!!.contains("not tombstoned"))

        // Cannot purge non-tombstoned job
        assertFalse(scheduler.purgeTombstonedJob("unreg-b").success)
        // Cannot purge job with local handler even if tombstoned
        assertTrue(scheduler.tombstoneJob("active-local-job").success)
        assertFalse(scheduler.purgeTombstonedJob("active-local-job").success)
        assertTrue(scheduler.restoreJob("active-local-job").success)
        // Cannot purge tombstoned job that still has executions
        assertFalse(scheduler.purgeTombstonedJob("unreg-a").success)

        // Once executions are purged, purgeTombstonedJob deletes definition
        assertTrue(scheduler.tombstoneJob("unreg-b").success)
        assertTrue(
            store.cleanupCompletedExecutions(
                before = Instant.now(clock).plusSeconds(60),
                statuses = setOf(ExecutionStatus.CANCELLED),
                limit = 100
            ) >= 1
        )
        assertTrue(scheduler.purgeTombstonedJob("unreg-b").success)
        assertNull(store.getJob("unreg-b"))
    }

    @Test
    fun `tombstoned jobs are blocked across scheduler start registerJob poll trigger control APIs and mid-run completion`() = runTest {
        val clock = TestClock(testScheduler)
        val store = MockJobStore(clock)
        val tombRuns = AtomicInteger(0)
        val activeRuns = AtomicInteger(0)
        val inFlightEntered = CompletableDeferred<Unit>()
        val releaseInFlight = CompletableDeferred<Unit>()
        val failNextInFlight = AtomicBoolean(false)

        val tombstoneTime = Instant.now(clock).minusSeconds(30)
        val preTombstoned = JobDefinition(
            id = "tomb-poll-job",
            trigger = IntervalTrigger(Duration.ofMinutes(1)),
            tombstoned = true,
            tombstonedAt = tombstonedAtOrNull(tombstoneTime)
        )
        store.saveJob(preTombstoned)
        val prePending = JobExecution(jobId = "tomb-poll-job", scheduledAt = Instant.now(clock).minusSeconds(60))
        store.saveExecution(prePending)

        val inflightMode = AtomicReference("success")
        val config = KhronaConfig().apply {
            this.store = store
            pollBatchSize = 1
            pollingInterval = Duration.ofSeconds(10)
            job("tomb-poll-job") {
                every(Duration.ofMinutes(1))
                execute { tombRuns.incrementAndGet() }
            }
            job("active-unblocked-job") {
                every(Duration.ofMinutes(1))
                execute { activeRuns.incrementAndGet() }
            }
            job("inflight-tombstone-job") {
                every(Duration.ofMinutes(1))
                retry {
                    maxAttempts = 3
                    initialDelay(Duration.ofSeconds(1))
                    maxDelay(Duration.ofSeconds(5))
                }
                execute {
                    if (!inFlightEntered.isCompleted) inFlightEntered.complete(Unit)
                    releaseInFlight.await()
                    if (failNextInFlight.get()) {
                        throw IllegalStateException("fail after tombstoned")
                    }
                }
            }
        }
        val scheduler = Scheduler(config, backgroundScope, clock)
        config.jobs.forEach {
            if (it.id != "tomb-poll-job") store.saveJob(it)
        }
        // registerJob must preserve existing persisted tombstoned flag & timestamp and must not seed
        scheduler.registerJob(config.jobs[0])
        assertTrue(store.getJob("tomb-poll-job")!!.tombstoned)
        assertEquals(tombstoneTime, store.getJob("tomb-poll-job")!!.tombstonedAt)
        assertEquals(1, store.listExecutions(JobExecutionQuery(jobId = "tomb-poll-job")).size)

        // trigger / startJob / pauseJob / resumeJob reject tombstoned jobs
        assertThrows(IllegalStateException::class.java) {
            kotlinx.coroutines.runBlocking { scheduler.trigger("tomb-poll-job") }
        }
        assertFalse(scheduler.startJob("tomb-poll-job").success)
        assertFalse(scheduler.pauseJob("tomb-poll-job").success)
        assertFalse(scheduler.resumeJob("tomb-poll-job").success)

        // pollBatchSize = 1 must skip prePending without starving active-unblocked-job
        store.saveExecution(JobExecution(jobId = "active-unblocked-job", scheduledAt = Instant.now(clock).minusSeconds(1)))
        scheduler.pollAndExecute()
        runCurrent()
        assertEquals(0, tombRuns.get())
        assertEquals(1, activeRuns.get())
        assertEquals(ExecutionStatus.PENDING, store.getExecution(prePending.id)?.status)

        // Rolling restart start() must also preserve persisted tombstoned metadata and skip seeding
        val scheduler2 = Scheduler(
            KhronaConfig().apply {
                this.store = store
                pollingInterval = Duration.ofSeconds(10)
                job("tomb-poll-job") {
                    every(Duration.ofMinutes(1))
                    execute { tombRuns.incrementAndGet() }
                }
            },
            backgroundScope,
            clock
        )
        scheduler2.start()
        runCurrent()
        assertTrue(store.getJob("tomb-poll-job")!!.tombstoned)
        assertEquals(1, store.listExecutions(JobExecutionQuery(jobId = "tomb-poll-job")).size)
        scheduler2.stop()

        // Restore unblocks prePending on poll AND seeds initial execution when no active/pending run exists
        val seedTargetJob = JobDefinition(
            id = "tomb-restore-seed",
            trigger = IntervalTrigger(Duration.ofMinutes(1)),
            tombstoned = true,
            tombstonedAt = tombstoneTime
        )
        store.saveJob(seedTargetJob)
        scheduler.registerJob(seedTargetJob.copy(tombstoned = false, tombstonedAt = null, handler = {}))
        assertTrue(store.listExecutions(JobExecutionQuery(jobId = "tomb-restore-seed")).isEmpty())
        assertTrue(scheduler.restoreJob("tomb-restore-seed").success)
        assertEquals(
            1,
            store.listExecutions(JobExecutionQuery(jobId = "tomb-restore-seed", statuses = setOf(ExecutionStatus.PENDING))).size
        )

        val restored = scheduler.restoreJob("tomb-poll-job")
        assertTrue(restored.success)
        assertFalse(store.getJob("tomb-poll-job")!!.tombstoned)
        assertNull(store.getJob("tomb-poll-job")!!.tombstonedAt)
        scheduler.pollAndExecute()
        runCurrent()
        assertEquals(1, tombRuns.get())
        // Wait for prePending to reach terminal SUCCESS, and also cancel any newly seeded/next pending on pre-poll jobs before testing inflight
        store.cancelPendingExecutions("tomb-poll-job")
        store.cancelPendingExecutions("tomb-restore-seed")

        // Mid-run tombstoning stops recurring next execution after SUCCESS
        val inflightExec1 = scheduler.startJob("inflight-tombstone-job").affectedExecutionIds.single()
        scheduler.pollAndExecute()
        inFlightEntered.await()
        assertTrue(scheduler.tombstoneJob("inflight-tombstone-job").success)
        releaseInFlight.complete(Unit)
        runCurrent()

        assertEquals(ExecutionStatus.SUCCESS, store.getExecution(inflightExec1)?.status)
        assertTrue(
            store.listExecutions(JobExecutionQuery(jobId = "inflight-tombstone-job", statuses = setOf(ExecutionStatus.PENDING))).isEmpty(),
            "No recurring next run must be scheduled when a job is tombstoned mid-execution"
        )

        // Also test mid-run tombstoning stops retry scheduling after failure
        assertTrue(scheduler.restoreJob("inflight-tombstone-job").success)
        // Cancel initial seed from restore before starting explicit retry test
        store.cancelPendingExecutions("inflight-tombstone-job")
        failNextInFlight.set(true)
        val failEntered = CompletableDeferred<Unit>()
        val failRelease = CompletableDeferred<Unit>()
        val retryTestScheduler = Scheduler(
            KhronaConfig().apply {
                this.store = store
                pollBatchSize = 10
                job("retry-tomb-job") {
                    every(Duration.ofMinutes(1))
                    retry {
                        maxAttempts = 3
                        initialDelay(Duration.ofSeconds(1))
                    }
                    execute {
                        failEntered.complete(Unit)
                        failRelease.await()
                        throw IllegalStateException("fail after tombstone")
                    }
                }
            },
            backgroundScope,
            clock
        )
        retryTestScheduler.config.jobs.forEach { store.saveJob(it) }
        val retryExecId = retryTestScheduler.startJob("retry-tomb-job").affectedExecutionIds.single()
        retryTestScheduler.pollAndExecute()
        failEntered.await()
        assertTrue(retryTestScheduler.tombstoneJob("retry-tomb-job").success)
        failRelease.complete(Unit)
        runCurrent()

        assertEquals(ExecutionStatus.FAILED, store.getExecution(retryExecId)?.status)
        assertTrue(
            store.listExecutions(JobExecutionQuery(jobId = "retry-tomb-job", statuses = setOf(ExecutionStatus.PENDING))).isEmpty(),
            "No retry execution must be scheduled when a job is tombstoned mid-execution"
        )

        // Mid-run tombstoning with maxAttempts = 1 marks DEAD_LETTERED without scheduling next recurring run
        val exhaustEntered = CompletableDeferred<Unit>()
        val exhaustRelease = CompletableDeferred<Unit>()
        val exhaustScheduler = Scheduler(
            KhronaConfig().apply {
                this.store = store
                pollBatchSize = 10
                job("exhaust-tomb-job") {
                    every(Duration.ofMinutes(1))
                    retry { maxAttempts = 1 }
                    execute {
                        exhaustEntered.complete(Unit)
                        exhaustRelease.await()
                        throw IllegalStateException("exhaust after tombstone")
                    }
                }
            },
            backgroundScope,
            clock
        )
        exhaustScheduler.config.jobs.forEach { store.saveJob(it) }
        val exhaustExecId = exhaustScheduler.startJob("exhaust-tomb-job").affectedExecutionIds.single()
        exhaustScheduler.pollAndExecute()
        exhaustEntered.await()
        assertTrue(exhaustScheduler.tombstoneJob("exhaust-tomb-job").success)
        exhaustRelease.complete(Unit)
        runCurrent()

        assertEquals(ExecutionStatus.DEAD_LETTERED, store.getExecution(exhaustExecId)?.status)
        assertTrue(
            store.listExecutions(JobExecutionQuery(jobId = "exhaust-tomb-job", statuses = setOf(ExecutionStatus.PENDING))).isEmpty(),
            "No recurring next run must be scheduled after DEAD_LETTERED when tombstoned mid-execution"
        )
    }

    @Test
    fun `reconcileUnregisteredJobs supports all ReconciliationAction modes and jobIds filtering`() = runTest {
        val clock = TestClock(testScheduler)
        val store = MockJobStore(clock)

        val config = KhronaConfig().apply {
            this.store = store
            job("kept-job") {
                every(Duration.ofMinutes(1))
                execute {}
            }
        }
        val scheduler = Scheduler(config, backgroundScope, clock)
        config.jobs.forEach { store.saveJob(it) }

        val orphanEmpty = JobDefinition(id = "orphan-empty", trigger = IntervalTrigger(Duration.ofMinutes(1)))
        val orphanWithHistory = JobDefinition(id = "orphan-history", trigger = IntervalTrigger(Duration.ofMinutes(1)))
        val orphanPauseOnly = JobDefinition(id = "orphan-pause", trigger = IntervalTrigger(Duration.ofMinutes(1)))
        listOf(orphanEmpty, orphanWithHistory, orphanPauseOnly).forEach { store.saveJob(it) }

        val historyPending = JobExecution(jobId = "orphan-history", scheduledAt = Instant.now(clock), status = ExecutionStatus.PENDING)
        val historyDlq = JobExecution(jobId = "orphan-history", scheduledAt = Instant.now(clock).minusSeconds(10), status = ExecutionStatus.DEAD_LETTERED)
        store.saveExecution(historyPending)
        store.saveExecution(historyDlq)

        // REPORT_ONLY does not mutate
        val report = scheduler.reconcileUnregisteredJobs(action = ReconciliationAction.REPORT_ONLY)
        assertEquals(ReconciliationAction.REPORT_ONLY, report.action)
        assertEquals(3, report.matchedCount)
        assertEquals(3, report.succeededCount)
        assertEquals(0, report.failedCount)
        assertTrue(report.purgedJobIds.isEmpty())
        assertFalse(store.getJob("orphan-empty")!!.paused)

        // PAUSE filtered to orphan-pause only
        val pauseRes = scheduler.reconcileUnregisteredJobs(
            action = ReconciliationAction.PAUSE,
            jobIds = setOf("orphan-pause")
        )
        assertEquals(1, pauseRes.matchedCount)
        assertTrue(store.getJob("orphan-pause")!!.paused)
        assertFalse(store.getJob("orphan-history")!!.paused)

        // TOMBSTONE filtered to orphan-history
        val tombRes = scheduler.reconcileUnregisteredJobs(
            action = ReconciliationAction.TOMBSTONE,
            jobIds = setOf("orphan-history"),
            reason = "decommissioned"
        )
        assertEquals(listOf(historyPending.id), tombRes.cancelledExecutionIds)
        assertTrue(store.getJob("orphan-history")!!.tombstoned)
        assertEquals(ExecutionStatus.CANCELLED, store.getExecution(historyPending.id)?.status)

        // PURGE_IF_EMPTY handles already-tombstoned orphan-history (kept due to executions) plus clean empty orphans
        val purgeRes = scheduler.reconcileUnregisteredJobs(
            action = ReconciliationAction.PURGE_IF_EMPTY,
            reason = "sweep"
        )
        assertEquals(listOf("orphan-empty", "orphan-pause"), purgeRes.purgedJobIds)
        assertNull(store.getJob("orphan-empty"))
        assertNull(store.getJob("orphan-pause"))
        assertNotNull(store.getJob("orphan-history"))
        val historyEntry = purgeRes.entries.first { it.jobId == "orphan-history" }
        assertFalse(historyEntry.purged)
        assertTrue(historyEntry.result.reason!!.contains("retained"))
    }

    @Test
    fun `concurrent tombstone during completeExecution suppresses follow-up observer notifications`() = runTest {
        val baseStore = MockJobStore()
        val tombstoneBeforeComplete = mutableSetOf("race-success", "race-retry", "race-dlq")
        val racingStore = object : JobStore by baseStore {
            override suspend fun completeExecution(
                id: UUID,
                status: ExecutionStatus,
                error: String?,
                workerId: String?,
                nextExecution: JobExecution?
            ): Boolean {
                if (nextExecution != null && tombstoneBeforeComplete.remove(nextExecution.jobId)) {
                    val existing = baseStore.getJob(nextExecution.jobId)!!
                    baseStore.saveJob(existing.copy(tombstoned = true, tombstonedAt = Instant.now()))
                }
                return baseStore.completeExecution(id, status, error, workerId, nextExecution)
            }
        }

        val scheduledEvents = java.util.concurrent.CopyOnWriteArrayList<Pair<String, ScheduleReason>>()
        val retryEvents = java.util.concurrent.CopyOnWriteArrayList<String>()
        val observer = object : KhronaObserver {
            override fun onExecutionScheduled(jobId: String, reason: ScheduleReason) {
                scheduledEvents.add(jobId to reason)
            }

            override fun onRetryScheduled(context: ExecutionContext, nextAttempt: Int, delay: Duration, errorType: String) {
                retryEvents.add(context.jobId)
            }
        }

        val clock = Clock.fixed(Instant.parse("2026-06-01T12:00:00Z"), ZoneId.of("UTC"))
        val config = KhronaConfig().apply {
            this.store = racingStore
            this.observer = observer
            pollingInterval = Duration.ofMillis(20)
            job("race-success") {
                every(Duration.ofMinutes(1))
                execute {}
            }
            job("race-retry") {
                every(Duration.ofMinutes(1))
                retry {
                    maxAttempts = 3
                    initialDelay = Duration.ofSeconds(5)
                }
                execute { throw IllegalStateException("retryable boom") }
            }
            job("race-dlq") {
                every(Duration.ofMinutes(1))
                retry {
                    maxAttempts = 1
                }
                execute { throw IllegalStateException("terminal boom") }
            }
        }

        val scheduler = Scheduler(config, backgroundScope, clock)
        config.jobs.forEach { baseStore.saveJob(it) }
        val sExec = JobExecution(jobId = "race-success", scheduledAt = Instant.now(clock).minusSeconds(1))
        val rExec = JobExecution(jobId = "race-retry", scheduledAt = Instant.now(clock).minusSeconds(1))
        val dExec = JobExecution(jobId = "race-dlq", scheduledAt = Instant.now(clock).minusSeconds(1))
        listOf(sExec, rExec, dExec).forEach { baseStore.saveExecution(it) }

        scheduler.start()
        try {
            advanceTimeBy(200)
            runCurrent()
        } finally {
            scheduler.stop()
        }

        assertEquals(ExecutionStatus.SUCCESS, baseStore.getExecution(sExec.id)?.status)
        assertEquals(ExecutionStatus.FAILED, baseStore.getExecution(rExec.id)?.status)
        assertEquals(ExecutionStatus.DEAD_LETTERED, baseStore.getExecution(dExec.id)?.status)
        assertEquals(1L, baseStore.countExecutions(JobExecutionQuery(jobId = "race-success")))
        assertEquals(1L, baseStore.countExecutions(JobExecutionQuery(jobId = "race-retry")))
        assertEquals(1L, baseStore.countExecutions(JobExecutionQuery(jobId = "race-dlq")))
        assertTrue(
            scheduledEvents.none { it.second == ScheduleReason.RECURRING_NEXT || it.second == ScheduleReason.RETRY },
            "Expected no RECURRING_NEXT/RETRY observer events when store suppressed follow-up due to concurrent tombstone, got: $scheduledEvents"
        )
        assertTrue(
            retryEvents.isEmpty(),
            "Expected no onRetryScheduled events when store suppressed retry due to concurrent tombstone, got: $retryEvents"
        )
    }

    private fun tombstonedAtOrNull(value: Instant): Instant = value
}
