package io.khrona.core.testing

import io.khrona.core.ExecutionStatus
import io.khrona.core.HealthStatus
import io.khrona.core.IntervalTrigger
import io.khrona.core.JobDefinition
import io.khrona.core.JobExecution
import io.khrona.core.JobExecutionQuery
import io.khrona.core.JobHandler
import io.khrona.core.JobStore
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assertions.fail
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant
import java.util.UUID

interface JobStoreContract {
    fun createStore(): JobStore

    @Test
    fun `stores and retrieves job definitions`() = runTest {
        val store = createStore()
        val job = JobDefinition(
            id = "contract-job",
            description = "Contract job",
            handler = {},
            trigger = IntervalTrigger(Duration.ofMinutes(1))
        )

        store.saveJob(job)

        val saved = store.getJob(job.id)
        assertNotNull(saved)
        assertEquals(job.id, saved?.id)
        assertEquals(job.description, saved?.description)
        assertTrue(saved?.trigger is IntervalTrigger)
    }

    @Test
    fun `lists only due pending executions with a bounded limit`() = runTest {
        val store = createStore()
        val testRunId = UUID.randomUUID()
        val now = Instant.parse("2030-01-01T00:00:00Z")
        val due1 = JobExecution(jobId = "contract-due-1-$testRunId", scheduledAt = now.minusSeconds(2))
        val due2 = JobExecution(jobId = "contract-due-2-$testRunId", scheduledAt = now.minusSeconds(1))
        val future = JobExecution(jobId = "contract-future-$testRunId", scheduledAt = now.plusSeconds(1))

        store.saveExecution(due1)
        store.saveExecution(due2)
        store.saveExecution(future)

        val eligible = store.listEligibleExecutions(now, limit = Int.MAX_VALUE)
            .filter { it.id == due1.id || it.id == due2.id || it.id == future.id }

        assertEquals(setOf(due1.id, due2.id), eligible.map { it.id }.toSet())
    }

    @Test
    fun `claims an execution only once`() = runTest {
        val store = createStore()
        val execution = JobExecution(jobId = "claim-job", scheduledAt = Instant.now())
        store.saveExecution(execution)

        val claimed = store.claimExecution(execution.id, "worker-1", Duration.ofMinutes(5))
        val claimedAgain = store.claimExecution(execution.id, "worker-2", Duration.ofMinutes(5))

        assertTrue(claimed)
        assertFalse(claimedAgain)

        val updated = store.getExecution(execution.id)
        assertEquals(ExecutionStatus.CLAIMED, updated?.status)
        assertEquals("worker-1", updated?.workerId)
    }

    @Test
    fun `updates terminal execution status`() = runTest {
        val store = createStore()
        val execution = JobExecution(jobId = "status-job", scheduledAt = Instant.now())
        store.saveExecution(execution)

        store.updateExecutionStatus(execution.id, ExecutionStatus.SUCCESS)

        val updated = store.getExecution(execution.id)
        assertEquals(ExecutionStatus.SUCCESS, updated?.status)
        assertNotNull(updated?.completedAt)
    }

    @Test
    fun `expired claims become eligible and reclaimable`() = runTest {
        val store = createStore()
        val execution = JobExecution(jobId = "lease-job", scheduledAt = Instant.now().minusSeconds(60))
        store.saveExecution(execution)

        val claimed = store.claimExecution(execution.id, "worker-1", Duration.ofSeconds(-10))
        assertTrue(claimed)

        val eligible = store.listEligibleExecutions(Instant.now())
            .filter { it.id == execution.id }
        assertEquals(1, eligible.size)
        assertEquals(execution.id, eligible.single().id)

        val reclaimed = store.claimExecution(execution.id, "worker-2", Duration.ofMinutes(5))
        assertTrue(reclaimed)
        assertEquals("worker-2", store.getExecution(execution.id)?.workerId)
    }

    @Test
    fun `lock is held only while execution is active`() = runTest {
        val store = createStore()
        val lockKey = "contract-lock"
        val execution = JobExecution(jobId = "lock-job", scheduledAt = Instant.now(), lockKey = lockKey)
        store.saveExecution(execution)

        assertFalse(store.isLockHeld(lockKey))

        store.claimExecution(execution.id, "worker-1", Duration.ofMinutes(5))
        assertTrue(store.isLockHeld(lockKey))

        store.updateExecutionStatus(execution.id, ExecutionStatus.SUCCESS)
        assertFalse(store.isLockHeld(lockKey))
    }

    @Test
    fun `heartbeat extends active lease`() = runTest {
        val store = createStore()
        val execution = JobExecution(jobId = "heartbeat-job", scheduledAt = Instant.now())
        store.saveExecution(execution)

        store.claimExecution(execution.id, "worker-1", Duration.ofSeconds(5))
        val firstExpiry = store.getExecution(execution.id)?.expiresAt

        val heartbeated = store.heartbeat(execution.id, "worker-1", Duration.ofMinutes(1))
        val secondExpiry = store.getExecution(execution.id)?.expiresAt

        assertTrue(heartbeated)
        assertNotNull(firstExpiry)
        assertNotNull(secondExpiry)
        assertTrue(secondExpiry!! > firstExpiry!!)
    }

    @Test
    fun `heartbeat rejects a former worker after another worker reclaims the execution`() = runTest {
        val store = createStore()
        val execution = JobExecution(
            jobId = "reclaimed-heartbeat-job",
            scheduledAt = Instant.now()
        )
        store.saveExecution(execution)

        assertTrue(store.claimExecution(execution.id, "old-worker", Duration.ofSeconds(-5)))
        assertTrue(store.claimExecution(execution.id, "new-worker", Duration.ofMinutes(1)))

        assertFalse(
            store.heartbeat(execution.id, "old-worker", Duration.ofMinutes(1)),
            "A former worker must not extend the lease owned by the new worker"
        )
        assertEquals("new-worker", store.getExecution(execution.id)?.workerId)
    }

    @Test
    fun `heartbeat rejects an expired lease even before reclamation`() = runTest {
        val store = createStore()
        val execution = JobExecution(
            jobId = "expired-heartbeat-job",
            scheduledAt = Instant.now()
        )
        store.saveExecution(execution)

        assertTrue(store.claimExecution(execution.id, "worker-1", Duration.ofSeconds(-5)))
        val expiredLease = store.getExecution(execution.id)?.expiresAt

        assertFalse(
            store.heartbeat(execution.id, "worker-1", Duration.ofMinutes(1)),
            "An expired lease must not be revived by heartbeat even before another worker reclaims it"
        )
        assertEquals(expiredLease, store.getExecution(execution.id)?.expiresAt)
    }

    @Test
    fun `updateExecutionStatus rejects stale worker ownership and non-active states when workerId is supplied`() = runTest {
        val store = createStore()
        val reclaimed = JobExecution(
            jobId = "fenced-reclaimed-status-job",
            scheduledAt = Instant.now(),
            lockKey = "fenced-reclaimed-lock"
        )
        val superseded = JobExecution(
            jobId = "fenced-superseded-status-job",
            scheduledAt = Instant.now(),
            lockKey = "fenced-superseded-lock"
        )
        store.saveExecution(reclaimed)
        store.saveExecution(superseded)

        assertTrue(store.claimExecution(reclaimed.id, "old-worker", Duration.ofSeconds(-5)))
        assertTrue(store.claimExecution(reclaimed.id, "new-worker", Duration.ofMinutes(1)))

        assertFalse(
            store.updateExecutionStatus(reclaimed.id, ExecutionStatus.SUCCESS, workerId = "old-worker"),
            "Stale worker must not overwrite reclaimed execution status"
        )
        assertEquals(ExecutionStatus.CLAIMED, store.getExecution(reclaimed.id)?.status)
        assertEquals("new-worker", store.getExecution(reclaimed.id)?.workerId)
        assertTrue(store.isLockHeld("fenced-reclaimed-lock"))

        assertTrue(store.updateExecutionStatus(reclaimed.id, ExecutionStatus.RUNNING, workerId = "new-worker"))
        assertEquals(ExecutionStatus.RUNNING, store.getExecution(reclaimed.id)?.status)

        assertTrue(store.updateExecutionStatus(reclaimed.id, ExecutionStatus.PENDING, error = "Released", workerId = "new-worker"))
        val released = store.getExecution(reclaimed.id)
        assertEquals(ExecutionStatus.PENDING, released?.status)
        assertNull(released?.workerId)
        assertNull(released?.expiresAt)
        assertNull(released?.startedAt)

        assertTrue(store.claimExecution(superseded.id, "worker-a", Duration.ofMinutes(1)))
        assertEquals(listOf(superseded.id), store.supersedeExecutionsByLockKey("fenced-superseded-lock"))
        assertFalse(
            store.updateExecutionStatus(superseded.id, ExecutionStatus.RUNNING, workerId = "worker-a"),
            "Superseded execution must not transition back to RUNNING"
        )
        assertEquals(ExecutionStatus.SUPERSEDED, store.getExecution(superseded.id)?.status)
    }

    @Test
    fun `purges terminal executions completed before cutoff up to limit`() = runTest {
        val store = createStore()
        val testRunId = UUID.randomUUID()
        val cutoff = Instant.parse("2030-01-01T12:00:00Z")
        store.cleanupCompletedExecutions(before = Instant.now().plusSeconds(3600), limit = 100_000)

        val oldSuccess = JobExecution(jobId = "cleanup-succ-$testRunId", scheduledAt = cutoff.minusSeconds(100))
        val oldSuperseded = JobExecution(jobId = "cleanup-super-$testRunId", scheduledAt = cutoff.minusSeconds(90))
        val oldMisfired = JobExecution(jobId = "cleanup-misfired-$testRunId", scheduledAt = cutoff.minusSeconds(80))
        val oldDeadLetter = JobExecution(jobId = "cleanup-dead-$testRunId", scheduledAt = cutoff.minusSeconds(70))
        val activePending = JobExecution(jobId = "cleanup-pending-$testRunId", scheduledAt = cutoff.minusSeconds(60))

        val all = listOf(oldSuccess, oldSuperseded, oldMisfired, oldDeadLetter, activePending)
        all.forEach { store.saveExecution(it) }

        store.updateExecutionStatus(oldSuccess.id, ExecutionStatus.SUCCESS)
        store.updateExecutionStatus(oldSuperseded.id, ExecutionStatus.SUPERSEDED)
        store.updateExecutionStatus(oldMisfired.id, ExecutionStatus.MISFIRED)
        store.updateExecutionStatus(oldDeadLetter.id, ExecutionStatus.DEAD_LETTERED)

        // Cutoff is set in the future of the completion times, so old executions are older than cutoff.
        val futureCutoff = Instant.now().plusSeconds(60)

        // Clean up only SUCCESS, SUPERSEDED, MISFIRED with limit = 2
        val cleanedBatch1 = store.cleanupCompletedExecutions(
            before = futureCutoff,
            statuses = setOf(ExecutionStatus.SUCCESS, ExecutionStatus.SUPERSEDED, ExecutionStatus.MISFIRED),
            limit = 2
        )
        assertEquals(2, cleanedBatch1)

        // Clean up remaining
        val cleanedBatch2 = store.cleanupCompletedExecutions(
            before = futureCutoff,
            statuses = setOf(ExecutionStatus.SUCCESS, ExecutionStatus.SUPERSEDED, ExecutionStatus.MISFIRED),
            limit = 10
        )
        assertEquals(1, cleanedBatch2)

        // Ensure target old executions were removed
        val deletedCount = listOf(oldSuccess, oldSuperseded, oldMisfired).count { store.getExecution(it.id) == null }
        assertEquals(3, deletedCount)

        // Ensure DEAD_LETTERED and PENDING were preserved
        assertNotNull(store.getExecution(oldDeadLetter.id), "DEAD_LETTERED execution should not be cleaned up")
        assertNotNull(store.getExecution(activePending.id), "PENDING execution should not be cleaned up")

        // Zero limit or empty statuses should do nothing
        assertEquals(0, store.cleanupCompletedExecutions(before = futureCutoff, statuses = emptySet()))
        assertEquals(0, store.cleanupCompletedExecutions(before = futureCutoff, statuses = setOf(ExecutionStatus.DEAD_LETTERED), limit = 0))
    }

    @Test
    fun `saveExecution with PENDING does not overwrite an already claimed running or completed execution`() = runTest {
        val store = createStore()
        val now = Instant.now()
        val claimedExec = JobExecution(
            jobId = "contract-race-claimed-${UUID.randomUUID()}",
            scheduledAt = now.minusSeconds(1),
            status = ExecutionStatus.PENDING
        )
        store.saveExecution(claimedExec)
        assertTrue(store.claimExecution(claimedExec.id, "worker-a", Duration.ofMinutes(5)))

        // Late startup saveExecution with PENDING must not overwrite CLAIMED
        store.saveExecution(claimedExec.copy(status = ExecutionStatus.PENDING, workerId = null, expiresAt = null))
        assertEquals(ExecutionStatus.CLAIMED, store.getExecution(claimedExec.id)?.status)
        assertEquals("worker-a", store.getExecution(claimedExec.id)?.workerId)

        // Transition to SUCCESS and verify late startup saveExecution with PENDING does not overwrite terminal status
        assertTrue(store.updateExecutionStatus(claimedExec.id, ExecutionStatus.SUCCESS, workerId = "worker-a"))
        store.saveExecution(claimedExec.copy(status = ExecutionStatus.PENDING, workerId = null, expiresAt = null))
        assertEquals(ExecutionStatus.SUCCESS, store.getExecution(claimedExec.id)?.status)
    }

    @Test
    fun `seedInitialExecution skips seeding when another non-terminal execution exists for the job`() = runTest {
        val store = createStore()
        val jobId = "contract-seed-job-${UUID.randomUUID()}"
        val job = JobDefinition(
            id = jobId,
            handler = {},
            trigger = IntervalTrigger(Duration.ofHours(1))
        )
        store.saveJob(job)

        val firstTime = Instant.parse("2030-01-01T10:00:00Z")
        val secondTime = Instant.parse("2030-01-01T10:00:05Z")
        val firstExec = JobExecution(jobId = jobId, scheduledAt = firstTime)
        val secondExec = JobExecution(jobId = jobId, scheduledAt = secondTime)

        assertTrue(store.seedInitialExecution(firstExec))
        assertFalse(store.seedInitialExecution(firstExec), "Same execution ID must not be seeded twice")
        assertFalse(store.seedInitialExecution(secondExec), "Second chain must not be seeded while first is PENDING")
        assertNull(store.getExecution(secondExec.id))

        assertTrue(store.claimExecution(firstExec.id, "worker-1", Duration.ofMinutes(5)))
        assertFalse(store.seedInitialExecution(secondExec), "Second chain must not be seeded while first is CLAIMED")

        assertTrue(store.updateExecutionStatus(firstExec.id, ExecutionStatus.RUNNING, workerId = "worker-1"))
        assertFalse(store.seedInitialExecution(secondExec), "Second chain must not be seeded while first is RUNNING")

        // Complete and purge the execution via retention cleanup; re-saving the job and re-seeding the same deterministic ID must still be skipped
        assertTrue(store.updateExecutionStatus(firstExec.id, ExecutionStatus.SUCCESS, workerId = "worker-1"))
        val purged = store.cleanupCompletedExecutions(
            before = Instant.now().plusSeconds(3600),
            statuses = setOf(ExecutionStatus.SUCCESS),
            limit = 10_000
        )
        assertTrue(purged >= 1)
        assertNull(store.getExecution(firstExec.id))
        store.saveJob(job)
        assertFalse(
            store.seedInitialExecution(firstExec),
            "Previously seeded deterministic execution must not be re-seeded after retention cleanup and restart"
        )
    }

    @Test
    fun `listEligibleExecutions filters by jobIds before applying limit`() = runTest {
        val store = createStore()
        val now = Instant.now()
        val foreignJobId = "contract-foreign-${UUID.randomUUID()}"
        val localJobId = "contract-local-${UUID.randomUUID()}"

        repeat(3) { idx ->
            store.saveExecution(
                JobExecution(
                    jobId = foreignJobId,
                    scheduledAt = now.minusSeconds(100L - idx)
                )
            )
        }
        val localExec = JobExecution(
            jobId = localJobId,
            scheduledAt = now.minusSeconds(10)
        )
        store.saveExecution(localExec)

        assertTrue(store.listEligibleExecutions(now, limit = 0, jobIds = setOf(localJobId)).isEmpty())
        assertTrue(store.listEligibleExecutions(now, limit = 2, jobIds = emptySet()).isEmpty())

        val filtered = store.listEligibleExecutions(now, limit = 1, jobIds = setOf(localJobId))
        assertEquals(listOf(localExec.id), filtered.map { it.id })
    }

    @Test
    fun `completeExecution atomically updates status and schedules follow-up when ownership matches`() = runTest {
        val store = createStore()
        val now = Instant.now()
        val jobId = "contract-complete-${UUID.randomUUID()}"
        val current = JobExecution(jobId = jobId, scheduledAt = now.minusSeconds(10))
        val followUp = JobExecution(jobId = jobId, scheduledAt = now.plusSeconds(60))
        store.saveExecution(current)

        assertFalse(
            store.completeExecution(
                id = UUID.randomUUID(),
                status = ExecutionStatus.SUCCESS,
                workerId = "worker-1",
                nextExecution = followUp
            )
        )
        assertNull(store.getExecution(followUp.id))

        assertTrue(store.claimExecution(current.id, "worker-1", Duration.ofMinutes(5)))
        assertFalse(
            store.completeExecution(
                id = current.id,
                status = ExecutionStatus.SUCCESS,
                workerId = "wrong-worker",
                nextExecution = followUp
            ),
            "Mismatched workerId must not complete execution or schedule follow-up"
        )
        assertNull(store.getExecution(followUp.id))

        assertTrue(
            store.completeExecution(
                id = current.id,
                status = ExecutionStatus.SUCCESS,
                workerId = "worker-1",
                nextExecution = followUp
            )
        )
        assertEquals(ExecutionStatus.SUCCESS, store.getExecution(current.id)?.status)
        assertEquals(ExecutionStatus.PENDING, store.getExecution(followUp.id)?.status)
    }

    @Test
    fun `seedInitialExecution backfills completion marker for legacy completed execution before retention cleanup`() = runTest {
        val store = createStore()
        val jobId = "once-upgrade-${UUID.randomUUID()}"
        val job = JobDefinition(id = jobId, trigger = io.khrona.core.OneTimeTrigger(Instant.EPOCH))
        val execution = JobExecution(jobId = jobId, scheduledAt = Instant.EPOCH)

        // Simulate a job and completed execution persisted prior to upgrade (via saveJob + saveExecution)
        store.saveJob(job)
        store.saveExecution(execution)
        store.updateExecutionStatus(execution.id, ExecutionStatus.SUCCESS)

        assertFalse(store.seedInitialExecution(execution), "First seed after upgrade should skip existing completed row")
        assertTrue(store.cleanupCompletedExecutions(Instant.now().plusSeconds(3600)) >= 1)
        assertNull(store.getExecution(execution.id))

        assertFalse(
            store.seedInitialExecution(execution),
            "Legacy completed one-time job must remain marked as seeded even after retention cleanup"
        )
    }

    @Test
    fun `listExecutions filters by jobId, statuses, scheduled range boundaries, limit, and orders newest first`() = runTest {
        val store = createStore()
        val runId = UUID.randomUUID()
        val jobA = "query-job-a-$runId"
        val jobB = "query-job-b-$runId"
        val base = Instant.parse("2030-06-01T12:00:00Z")

        val (tieSmallerId, tieLargerId) = listOf(UUID.randomUUID(), UUID.randomUUID()).sortedBy { it.toString() }

        val execBeforeFrom = JobExecution(
            jobId = jobA,
            scheduledAt = base.minusMillis(1),
            status = ExecutionStatus.SUCCESS
        )
        val execAtFrom = JobExecution(
            jobId = jobA,
            scheduledAt = base,
            status = ExecutionStatus.FAILED
        )
        val execTieSmall = JobExecution(
            id = tieSmallerId,
            jobId = jobA,
            scheduledAt = base.plusSeconds(10),
            status = ExecutionStatus.PENDING
        )
        val execTieLarge = JobExecution(
            id = tieLargerId,
            jobId = jobA,
            scheduledAt = base.plusSeconds(10),
            status = ExecutionStatus.RUNNING
        )
        val execAtUntil = JobExecution(
            jobId = jobA,
            scheduledAt = base.plusSeconds(20),
            status = ExecutionStatus.CANCELLED
        )
        val execAfterUntil = JobExecution(
            jobId = jobA,
            scheduledAt = base.plusSeconds(20).plusMillis(1),
            status = ExecutionStatus.PENDING
        )
        val execOtherJob = JobExecution(
            jobId = jobB,
            scheduledAt = base.plusSeconds(15),
            status = ExecutionStatus.SUCCESS
        )

        listOf(
            execBeforeFrom,
            execAtFrom,
            execTieSmall,
            execTieLarge,
            execAtUntil,
            execAfterUntil,
            execOtherJob
        ).forEach { store.saveExecution(it) }

        // Full jobA listing ordered newest first, tie-broken by id DESC
        val allJobA = store.listExecutions(JobExecutionQuery(jobId = jobA))
        assertEquals(
            listOf(
                execAfterUntil.id,
                execAtUntil.id,
                execTieLarge.id,
                execTieSmall.id,
                execAtFrom.id,
                execBeforeFrom.id
            ),
            allJobA.map { it.id }
        )

        // Single status & multiple statuses filtering
        val onlyFailed = store.listExecutions(
            JobExecutionQuery(jobId = jobA, statuses = setOf(ExecutionStatus.FAILED))
        )
        assertEquals(listOf(execAtFrom.id), onlyFailed.map { it.id })

        val failedOrCancelled = store.listExecutions(
            JobExecutionQuery(jobId = jobA, statuses = setOf(ExecutionStatus.FAILED, ExecutionStatus.CANCELLED))
        )
        assertEquals(listOf(execAtUntil.id, execAtFrom.id), failedOrCancelled.map { it.id })

        // Empty status set returns empty list
        assertTrue(store.listExecutions(JobExecutionQuery(jobId = jobA, statuses = emptySet())).isEmpty())

        // Cross-job query (jobId = null)
        val allSuccess = store.listExecutions(JobExecutionQuery(statuses = setOf(ExecutionStatus.SUCCESS)))
        assertEquals(listOf(execOtherJob.id, execBeforeFrom.id), allSuccess.map { it.id })

        // Inclusive scheduledFrom and scheduledUntil boundaries
        val boundedRange = store.listExecutions(
            JobExecutionQuery(
                jobId = jobA,
                scheduledFrom = base,
                scheduledUntil = base.plusSeconds(20)
            )
        )
        assertEquals(
            listOf(execAtUntil.id, execTieLarge.id, execTieSmall.id, execAtFrom.id),
            boundedRange.map { it.id }
        )

        val fromOnly = store.listExecutions(JobExecutionQuery(jobId = jobA, scheduledFrom = base.plusSeconds(20)))
        assertEquals(listOf(execAfterUntil.id, execAtUntil.id), fromOnly.map { it.id })

        val untilOnly = store.listExecutions(JobExecutionQuery(jobId = jobA, scheduledUntil = base))
        assertEquals(listOf(execAtFrom.id, execBeforeFrom.id), untilOnly.map { it.id })

        // Bounded limit
        val topTwo = store.listExecutions(JobExecutionQuery(jobId = jobA, limit = 2))
        assertEquals(listOf(execAfterUntil.id, execAtUntil.id), topTwo.map { it.id })

        val topOne = store.listExecutions(JobExecutionQuery(jobId = jobA, limit = 1))
        assertEquals(listOf(execAfterUntil.id), topOne.map { it.id })
    }

    @Test
    fun `CANCELLED status is terminal sets completedAt releases locks and is eligible for retention cleanup`() = runTest {
        val store = createStore()
        val lockKey = "cancelled-lock-${UUID.randomUUID()}"
        val execution = JobExecution(
            jobId = "cancelled-job-${UUID.randomUUID()}",
            scheduledAt = Instant.now().minusSeconds(10),
            lockKey = lockKey
        )
        store.saveExecution(execution)

        assertTrue(store.claimExecution(execution.id, "worker-1", Duration.ofMinutes(5)))
        assertTrue(store.isLockHeld(lockKey))

        assertTrue(
            store.updateExecutionStatus(
                id = execution.id,
                status = ExecutionStatus.CANCELLED,
                error = "Stopped locally",
                workerId = "worker-1"
            )
        )

        val updated = store.getExecution(execution.id)
        assertEquals(ExecutionStatus.CANCELLED, updated?.status)
        assertNotNull(updated?.completedAt)
        assertFalse(store.isLockHeld(lockKey))
        assertFalse(store.listEligibleExecutions(Instant.now()).any { it.id == execution.id })

        val cleaned = store.cleanupCompletedExecutions(
            before = Instant.now().plusSeconds(60),
            statuses = setOf(ExecutionStatus.CANCELLED),
            limit = 100
        )
        assertEquals(1, cleaned)
        assertNull(store.getExecution(execution.id))
    }

    @Test
    fun `stores and retrieves JobDefinition paused flag`() = runTest {
        val store = createStore()
        val jobId = "paused-contract-${UUID.randomUUID()}"
        val activeJob = JobDefinition(
            id = jobId,
            handler = {},
            trigger = IntervalTrigger(Duration.ofMinutes(1)),
            paused = false
        )
        store.saveJob(activeJob)
        assertFalse(store.getJob(jobId)!!.paused)

        store.saveJob(activeJob.copy(paused = true))
        assertTrue(store.getJob(jobId)!!.paused)
    }

    @Test
    fun `claimExecution rejects paused jobs including expired claims and succeeds after resume`() = runTest {
        val store = createStore()
        val jobId = "paused-claim-contract-${UUID.randomUUID()}"
        val job = JobDefinition(
            id = jobId,
            handler = {},
            trigger = IntervalTrigger(Duration.ofMinutes(1)),
            paused = true
        )
        store.saveJob(job)

        val pendingExec = JobExecution(
            jobId = jobId,
            scheduledAt = Instant.now().minusSeconds(10),
            status = ExecutionStatus.PENDING
        )
        store.saveExecution(pendingExec)

        assertFalse(store.claimExecution(pendingExec.id, "worker-1", Duration.ofMinutes(1)))
        val stillPending = store.getExecution(pendingExec.id)
        assertEquals(ExecutionStatus.PENDING, stillPending?.status)
        assertNull(stillPending?.workerId)
        assertNull(stillPending?.expiresAt)

        store.saveJob(job.copy(paused = false))
        assertTrue(store.claimExecution(pendingExec.id, "worker-1", Duration.ofMinutes(1)))
        assertEquals(ExecutionStatus.CLAIMED, store.getExecution(pendingExec.id)?.status)

        val expiredExec = JobExecution(
            jobId = jobId,
            scheduledAt = Instant.now().minusSeconds(5),
            status = ExecutionStatus.PENDING
        )
        store.saveExecution(expiredExec)
        assertTrue(store.claimExecution(expiredExec.id, "worker-1", Duration.ofSeconds(-5)))

        store.saveJob(job.copy(paused = true))
        assertFalse(store.claimExecution(expiredExec.id, "worker-2", Duration.ofMinutes(1)))
        assertEquals("worker-1", store.getExecution(expiredExec.id)?.workerId)

        store.saveJob(job.copy(paused = false))
        assertTrue(store.claimExecution(expiredExec.id, "worker-2", Duration.ofMinutes(1)))
        assertEquals("worker-2", store.getExecution(expiredExec.id)?.workerId)

        assertFalse(store.claimExecution(UUID.randomUUID(), "worker-1", Duration.ofMinutes(1)))
    }

    @Test
    fun `checkHealth reports UP with non-negative latency on a healthy store`() = runTest {
        val store = createStore()
        val health = store.checkHealth()

        assertEquals(HealthStatus.UP, health.status)
        assertFalse(health.latency.isNegative)
        assertNull(health.errorType)
    }

    @Test
    fun `countExecutions counts all matching executions across filters without applying query limit`() = runTest {
        val store = createStore()
        val runId = UUID.randomUUID()
        val targetJob = "count-target-$runId"
        val otherJob = "count-other-$runId"
        val base = Instant.parse("2031-03-01T12:00:00Z")

        val dlq1 = JobExecution(jobId = targetJob, scheduledAt = base, status = ExecutionStatus.DEAD_LETTERED)
        val dlq2 = JobExecution(jobId = targetJob, scheduledAt = base.plusSeconds(10), status = ExecutionStatus.DEAD_LETTERED)
        val dlq3 = JobExecution(jobId = targetJob, scheduledAt = base.plusSeconds(20), status = ExecutionStatus.DEAD_LETTERED)
        val successSameJob = JobExecution(jobId = targetJob, scheduledAt = base.plusSeconds(30), status = ExecutionStatus.SUCCESS)
        val dlqOtherJob = JobExecution(jobId = otherJob, scheduledAt = base.plusSeconds(15), status = ExecutionStatus.DEAD_LETTERED)

        listOf(dlq1, dlq2, dlq3, successSameJob, dlqOtherJob).forEach { store.saveExecution(it) }

        assertEquals(
            3L,
            store.countExecutions(
                JobExecutionQuery(
                    jobId = targetJob,
                    statuses = setOf(ExecutionStatus.DEAD_LETTERED),
                    limit = 1
                )
            )
        )
        assertEquals(
            4L,
            store.countExecutions(JobExecutionQuery(jobId = targetJob, limit = 1))
        )
        assertEquals(
            4L,
            store.countExecutions(JobExecutionQuery(statuses = setOf(ExecutionStatus.DEAD_LETTERED), limit = 1))
        )
        assertEquals(
            0L,
            store.countExecutions(JobExecutionQuery(jobId = targetJob, statuses = emptySet()))
        )
        assertEquals(
            2L,
            store.countExecutions(
                JobExecutionQuery(
                    jobId = targetJob,
                    statuses = setOf(ExecutionStatus.DEAD_LETTERED),
                    scheduledFrom = base.plusSeconds(10),
                    scheduledUntil = base.plusSeconds(20)
                )
            )
        )
    }

    @Test
    fun `claimExecution refuses claiming executions for tombstoned jobs and succeeds after restore`() = runTest {
        val store = createStore()
        val jobId = "tombstoned-claim-contract-${UUID.randomUUID()}"
        val tombstonedAt = Instant.parse("2031-04-01T00:00:00Z")
        val job = JobDefinition(
            id = jobId,
            handler = {},
            trigger = IntervalTrigger(Duration.ofMinutes(1)),
            tombstoned = true,
            tombstonedAt = tombstonedAt
        )
        store.saveJob(job)
        val persisted = store.getJob(jobId)
        assertTrue(persisted?.tombstoned == true)
        assertEquals(tombstonedAt, persisted?.tombstonedAt)

        val pendingExec = JobExecution(
            jobId = jobId,
            scheduledAt = Instant.now().minusSeconds(10),
            status = ExecutionStatus.PENDING
        )
        store.saveExecution(pendingExec)

        assertFalse(store.claimExecution(pendingExec.id, "worker-1", Duration.ofMinutes(1)))
        val stillPending = store.getExecution(pendingExec.id)
        assertEquals(ExecutionStatus.PENDING, stillPending?.status)
        assertNull(stillPending?.workerId)
        assertNull(stillPending?.expiresAt)

        store.saveJob(job.copy(tombstoned = false, tombstonedAt = null))
        assertTrue(store.claimExecution(pendingExec.id, "worker-1", Duration.ofMinutes(1)))
        assertEquals(ExecutionStatus.CLAIMED, store.getExecution(pendingExec.id)?.status)

        val expiredExec = JobExecution(
            jobId = jobId,
            scheduledAt = Instant.now().minusSeconds(5),
            status = ExecutionStatus.PENDING
        )
        store.saveExecution(expiredExec)
        assertTrue(store.claimExecution(expiredExec.id, "worker-1", Duration.ofSeconds(-5)))

        store.saveJob(job.copy(tombstoned = true, tombstonedAt = Instant.now()))
        assertFalse(store.claimExecution(expiredExec.id, "worker-2", Duration.ofMinutes(1)))
        assertEquals("worker-1", store.getExecution(expiredExec.id)?.workerId)

        store.saveJob(job.copy(tombstoned = false, tombstonedAt = null))
        assertTrue(store.claimExecution(expiredExec.id, "worker-2", Duration.ofMinutes(1)))
        assertEquals("worker-2", store.getExecution(expiredExec.id)?.workerId)
    }

    @Test
    fun `replayDeadLetterExecution atomically transitions DEAD_LETTERED to REPLAYED and inserts new PENDING execution`() = runTest {
        val store = createStore()
        val runId = UUID.randomUUID()
        val jobId = "replay-contract-$runId"
        val job = JobDefinition(
            id = jobId,
            handler = {},
            trigger = IntervalTrigger(Duration.ofMinutes(1)),
            lockKey = "lock-$jobId"
        )
        store.saveJob(job)

        val dlqExec = JobExecution(
            jobId = jobId,
            scheduledAt = Instant.now().minusSeconds(60),
            status = ExecutionStatus.DEAD_LETTERED,
            attempt = 3,
            error = "IllegalStateException: initial failure",
            lockKey = job.lockKey,
            payload = mapOf("orderId" to "ord-123"),
            correlationId = "corr-dlq-$runId"
        )
        store.saveExecution(dlqExec)

        val nonDlqPending = JobExecution(
            jobId = jobId,
            scheduledAt = Instant.now().minusSeconds(30),
            status = ExecutionStatus.PENDING
        )
        store.saveExecution(nonDlqPending)

        // Reject non-PENDING replayExecution
        try {
            store.replayDeadLetterExecution(
                dlqExec.id,
                JobExecution(jobId = jobId, scheduledAt = Instant.now(), status = ExecutionStatus.RUNNING)
            )
            fail("Expected IllegalArgumentException for non-PENDING replayExecution")
        } catch (_: IllegalArgumentException) {
            // Expected
        }

        // Missing source execution -> false
        assertFalse(
            store.replayDeadLetterExecution(
                UUID.randomUUID(),
                JobExecution(jobId = jobId, scheduledAt = Instant.now())
            )
        )

        // Non-DEAD_LETTERED source execution -> false without mutation
        assertFalse(
            store.replayDeadLetterExecution(
                nonDlqPending.id,
                JobExecution(jobId = jobId, scheduledAt = Instant.now())
            )
        )
        assertEquals(ExecutionStatus.PENDING, store.getExecution(nonDlqPending.id)?.status)

        // Mismatched jobId -> false without mutation
        val mismatchReplay = JobExecution(jobId = "other-job-$runId", scheduledAt = Instant.now())
        assertFalse(store.replayDeadLetterExecution(dlqExec.id, mismatchReplay))
        assertEquals(ExecutionStatus.DEAD_LETTERED, store.getExecution(dlqExec.id)?.status)
        assertNull(store.getExecution(mismatchReplay.id))

        // Duplicate replayExecution ID -> false without mutation
        assertFalse(
            store.replayDeadLetterExecution(
                dlqExec.id,
                JobExecution(id = nonDlqPending.id, jobId = jobId, scheduledAt = Instant.now())
            )
        )
        assertEquals(ExecutionStatus.DEAD_LETTERED, store.getExecution(dlqExec.id)?.status)

        // Tombstoned job -> false without mutation
        store.saveJob(job.copy(tombstoned = true, tombstonedAt = Instant.now()))
        val blockedReplay = JobExecution(jobId = jobId, scheduledAt = Instant.now())
        assertFalse(store.replayDeadLetterExecution(dlqExec.id, blockedReplay, auditError = "should-not-apply"))
        assertEquals(ExecutionStatus.DEAD_LETTERED, store.getExecution(dlqExec.id)?.status)
        assertNull(store.getExecution(blockedReplay.id))
        store.saveJob(job.copy(tombstoned = false, tombstonedAt = null))

        // Successful replay
        val replayExec = JobExecution(
            jobId = jobId,
            scheduledAt = Instant.now().minusSeconds(1),
            status = ExecutionStatus.PENDING,
            attempt = 0,
            lockKey = job.lockKey,
            payload = dlqExec.payload,
            correlationId = dlqExec.correlationId
        )
        assertTrue(
            store.replayDeadLetterExecution(
                deadLetterId = dlqExec.id,
                replayExecution = replayExec,
                auditError = "IllegalStateException: initial failure | [replayed: replayedAs=${replayExec.id}]"
            )
        )

        val updatedSource = store.getExecution(dlqExec.id)
        assertEquals(ExecutionStatus.REPLAYED, updatedSource?.status)
        assertNotNull(updatedSource?.completedAt)
        assertEquals(
            "IllegalStateException: initial failure | [replayed: replayedAs=${replayExec.id}]",
            updatedSource?.error
        )

        val persistedReplay = store.getExecution(replayExec.id)
        assertNotNull(persistedReplay)
        assertEquals(ExecutionStatus.PENDING, persistedReplay?.status)
        assertEquals(0, persistedReplay?.attempt)
        assertEquals("corr-dlq-$runId", persistedReplay?.correlationId)
        assertTrue(store.listEligibleExecutions(Instant.now().plusSeconds(5), jobIds = setOf(jobId)).any { it.id == replayExec.id })

        // Replaying an already REPLAYED execution returns false without creating another execution
        val duplicateReplay = JobExecution(jobId = jobId, scheduledAt = Instant.now())
        assertFalse(store.replayDeadLetterExecution(dlqExec.id, duplicateReplay))
        assertNull(store.getExecution(duplicateReplay.id))

        // Null auditError preserves existing error
        val dlqPreserve = JobExecution(
            jobId = jobId,
            scheduledAt = Instant.now().minusSeconds(50),
            status = ExecutionStatus.PENDING
        )
        store.saveExecution(dlqPreserve)
        assertTrue(store.updateExecutionStatus(dlqPreserve.id, ExecutionStatus.DEAD_LETTERED, error = "preserved-error"))
        val preserveReplay = JobExecution(jobId = jobId, scheduledAt = Instant.now().minusSeconds(1))
        assertTrue(store.replayDeadLetterExecution(dlqPreserve.id, preserveReplay, auditError = null))
        assertEquals(ExecutionStatus.REPLAYED, store.getExecution(dlqPreserve.id)?.status)
        assertEquals("preserved-error", store.getExecution(dlqPreserve.id)?.error)
    }

    @Test
    fun `cancelPendingExecutions cancels only PENDING executions for target job`() = runTest {
        val store = createStore()
        val runId = UUID.randomUUID()
        val targetJob = "cancel-pending-target-$runId"
        val otherJob = "cancel-pending-other-$runId"
        val base = Instant.now().minusSeconds(60)

        val pendingOne = JobExecution(jobId = targetJob, scheduledAt = base, status = ExecutionStatus.PENDING)
        val pendingTwo = JobExecution(jobId = targetJob, scheduledAt = base.plusSeconds(1), status = ExecutionStatus.PENDING, error = "old-note")
        val claimedExec = JobExecution(jobId = targetJob, scheduledAt = base.plusSeconds(2), status = ExecutionStatus.PENDING)
        val runningExec = JobExecution(jobId = targetJob, scheduledAt = base.plusSeconds(3), status = ExecutionStatus.PENDING)
        val successExec = JobExecution(jobId = targetJob, scheduledAt = base.plusSeconds(4), status = ExecutionStatus.SUCCESS)
        val dlqExec = JobExecution(jobId = targetJob, scheduledAt = base.plusSeconds(5), status = ExecutionStatus.DEAD_LETTERED)
        val otherPending = JobExecution(jobId = otherJob, scheduledAt = base.plusSeconds(6), status = ExecutionStatus.PENDING)

        listOf(pendingOne, pendingTwo, claimedExec, runningExec, successExec, dlqExec, otherPending)
            .forEach { store.saveExecution(it) }
        assertTrue(store.updateExecutionStatus(otherPending.id, ExecutionStatus.PENDING, error = "keep-other-error"))

        assertTrue(store.claimExecution(claimedExec.id, "worker-a", Duration.ofMinutes(5)))
        assertTrue(store.claimExecution(runningExec.id, "worker-b", Duration.ofMinutes(5)))
        assertTrue(store.updateExecutionStatus(runningExec.id, ExecutionStatus.RUNNING, workerId = "worker-b"))

        val cancelledIds = store.cancelPendingExecutions(targetJob, error = "Job tombstoned")
        assertEquals(setOf(pendingOne.id, pendingTwo.id), cancelledIds.toSet())
        assertEquals(2, cancelledIds.size)

        listOf(pendingOne.id, pendingTwo.id).forEach { id ->
            val updated = store.getExecution(id)
            assertEquals(ExecutionStatus.CANCELLED, updated?.status)
            assertEquals("Job tombstoned", updated?.error)
            assertNotNull(updated?.completedAt)
        }

        assertEquals(ExecutionStatus.CLAIMED, store.getExecution(claimedExec.id)?.status)
        assertEquals(ExecutionStatus.RUNNING, store.getExecution(runningExec.id)?.status)
        assertEquals(ExecutionStatus.SUCCESS, store.getExecution(successExec.id)?.status)
        assertEquals(ExecutionStatus.DEAD_LETTERED, store.getExecution(dlqExec.id)?.status)
        assertEquals(ExecutionStatus.PENDING, store.getExecution(otherPending.id)?.status)

        assertTrue(store.cancelPendingExecutions(targetJob, error = "again").isEmpty())

        // Null error preserves existing error message
        val cancelledOther = store.cancelPendingExecutions(otherJob, error = null)
        assertEquals(listOf(otherPending.id), cancelledOther)
        val updatedOther = store.getExecution(otherPending.id)
        assertEquals(ExecutionStatus.CANCELLED, updatedOther?.status)
        assertEquals("keep-other-error", updatedOther?.error)
    }

    @Test
    fun `deleteJob removes job definition and clears initial seed marker`() = runTest {
        val store = createStore()
        val jobId = "delete-job-contract-${UUID.randomUUID()}"
        val job = JobDefinition(
            id = jobId,
            handler = {},
            trigger = IntervalTrigger(Duration.ofMinutes(1))
        )
        store.saveJob(job)

        val seedId = UUID.nameUUIDFromBytes("$jobId:initial".toByteArray())
        val initialExec = JobExecution(
            id = seedId,
            jobId = jobId,
            scheduledAt = Instant.now().minusSeconds(60)
        )
        assertTrue(store.seedInitialExecution(initialExec))
        assertTrue(store.updateExecutionStatus(seedId, ExecutionStatus.SUCCESS))
        assertEquals(
            1,
            store.cleanupCompletedExecutions(
                before = Instant.now().plusSeconds(60),
                statuses = setOf(ExecutionStatus.SUCCESS),
                limit = 100
            )
        )
        assertNull(store.getExecution(seedId))
        // Seed marker still prevents re-seeding while job remains persisted
        assertFalse(store.seedInitialExecution(initialExec))

        assertTrue(store.deleteJob(jobId))
        assertFalse(store.deleteJob(jobId))
        assertNull(store.getJob(jobId))
        assertFalse(store.listJobs().any { it.id == jobId })

        store.saveJob(job)
        assertTrue(store.seedInitialExecution(initialExec))
    }

    @Test
    fun `registerJobDefinition atomically preserves persisted paused and tombstoned state while updating definition fields`() = runTest {
        val store = createStore()
        val runId = UUID.randomUUID()
        val jobId = "register-contract-$runId"
        val initialHandler: JobHandler = {}
        val updatedHandler: JobHandler = {}
        val initialJob = JobDefinition(
            id = jobId,
            description = "initial",
            handler = initialHandler,
            trigger = IntervalTrigger(Duration.ofMinutes(1))
        )

        val registeredInitial = store.registerJobDefinition(initialJob)
        assertSame(initialHandler, registeredInitial.handler)
        assertEquals("initial", store.getJob(jobId)?.description)

        val seedId = UUID.nameUUIDFromBytes("$jobId:initial".toByteArray())
        val seedExec = JobExecution(
            id = seedId,
            jobId = jobId,
            scheduledAt = Instant.now().minusSeconds(60)
        )
        assertTrue(store.seedInitialExecution(seedExec))
        assertTrue(store.updateExecutionStatus(seedId, ExecutionStatus.SUCCESS))
        assertEquals(
            1,
            store.cleanupCompletedExecutions(
                before = Instant.now().plusSeconds(60),
                statuses = setOf(ExecutionStatus.SUCCESS),
                limit = 100
            )
        )
        assertNull(store.getExecution(seedId))

        // Registering while non-paused/non-tombstoned updates description without wiping seed marker
        val midUpdate = store.registerJobDefinition(
            initialJob.copy(description = "mid-updated", handler = updatedHandler)
        )
        assertEquals("mid-updated", midUpdate.description)
        assertFalse(midUpdate.paused)
        assertFalse(midUpdate.tombstoned)
        assertNull(midUpdate.tombstonedAt)
        assertFalse(store.seedInitialExecution(seedExec))

        // Persist paused & tombstoned flags, then re-register with reset flags
        val tombAt = Instant.now().minusSeconds(30)
        store.saveJob(initialJob.copy(paused = true, tombstoned = true, tombstonedAt = tombAt))

        val updatedIncoming = JobDefinition(
            id = jobId,
            description = "updated",
            handler = updatedHandler,
            trigger = IntervalTrigger(Duration.ofMinutes(2)),
            paused = false,
            tombstoned = false,
            tombstonedAt = null
        )
        val registeredUpdated = store.registerJobDefinition(updatedIncoming)
        assertSame(updatedHandler, registeredUpdated.handler)
        assertEquals("updated", registeredUpdated.description)
        assertTrue(registeredUpdated.paused)
        assertTrue(registeredUpdated.tombstoned)
        assertEquals(tombAt, registeredUpdated.tombstonedAt)

        val persisted = store.getJob(jobId)
        assertNotNull(persisted)
        assertEquals("updated", persisted?.description)
        assertTrue(persisted?.paused == true)
        assertTrue(persisted?.tombstoned == true)
        assertEquals(tombAt, persisted?.tombstonedAt)
        assertFalse(store.seedInitialExecution(seedExec))

        // Clearing tombstone preserves the original seed marker (not wiped by registerJobDefinition)
        store.saveJob(persisted!!.copy(tombstoned = false, tombstonedAt = null))
        assertFalse(store.seedInitialExecution(seedExec))

        // Incoming tombstoned = true with tombstonedAt on a fresh job persists both
        val freshTombId = "register-contract-incoming-tomb-$runId"
        val incomingAt = Instant.now().minusSeconds(15)
        val incomingTombJob = JobDefinition(
            id = freshTombId,
            description = "retired",
            trigger = IntervalTrigger(Duration.ofMinutes(1)),
            tombstoned = true,
            tombstonedAt = incomingAt
        )
        val registeredTomb = store.registerJobDefinition(incomingTombJob)
        assertTrue(registeredTomb.tombstoned)
        assertEquals(incomingAt, registeredTomb.tombstonedAt)
        assertTrue(store.getJob(freshTombId)?.tombstoned == true)
        assertEquals(incomingAt, store.getJob(freshTombId)?.tombstonedAt)
    }

    @Test
    fun `completeExecution suppresses nextExecution atomically when job is tombstoned`() = runTest {
        val store = createStore()
        val jobId = "complete-tombstone-contract-${UUID.randomUUID()}"
        val job = JobDefinition(
            id = jobId,
            handler = {},
            trigger = IntervalTrigger(Duration.ofMinutes(1))
        )
        store.saveJob(job)

        val exec = JobExecution(jobId = jobId, scheduledAt = Instant.now().minusSeconds(10))
        store.saveExecution(exec)
        assertTrue(store.claimExecution(exec.id, "worker-1", Duration.ofMinutes(5)))

        store.saveJob(job.copy(tombstoned = true, tombstonedAt = Instant.now()))

        val followUp = JobExecution(jobId = jobId, scheduledAt = Instant.now().minusSeconds(1))
        assertTrue(
            store.completeExecution(
                id = exec.id,
                status = ExecutionStatus.SUCCESS,
                workerId = "worker-1",
                nextExecution = followUp
            )
        )

        val completed = store.getExecution(exec.id)
        assertEquals(ExecutionStatus.SUCCESS, completed?.status)
        assertNotNull(completed?.completedAt)
        assertNull(store.getExecution(followUp.id))
        assertFalse(
            store.listEligibleExecutions(Instant.now().plusSeconds(60), jobIds = setOf(jobId))
                .any { it.id == followUp.id }
        )
    }

    @Test
    fun `seedInitialExecution returns false without persisting or marking seed when job is tombstoned`() = runTest {
        val store = createStore()
        val jobId = "seed-tombstone-contract-${UUID.randomUUID()}"
        val tombJob = JobDefinition(
            id = jobId,
            handler = {},
            trigger = IntervalTrigger(Duration.ofMinutes(1)),
            tombstoned = true,
            tombstonedAt = Instant.now()
        )
        store.saveJob(tombJob)

        val seedExec = JobExecution(jobId = jobId, scheduledAt = Instant.now().minusSeconds(5))
        assertFalse(store.seedInitialExecution(seedExec))
        assertNull(store.getExecution(seedExec.id))

        store.saveJob(tombJob.copy(tombstoned = false, tombstonedAt = null))
        assertTrue(store.seedInitialExecution(seedExec))
        assertEquals(ExecutionStatus.PENDING, store.getExecution(seedExec.id)?.status)
    }

    @Test
    fun `saveExecutionIfAbsent inserts once and preserves pending payload on duplicate`() = runTest {
        val store = createStore()
        val jobId = "idempotency-contract-${UUID.randomUUID()}"
        val job = JobDefinition(
            id = jobId,
            handler = {},
            trigger = IntervalTrigger(Duration.ofMinutes(1))
        )
        store.saveJob(job)

        val executionId = UUID.randomUUID()
        val first = JobExecution(
            id = executionId,
            jobId = jobId,
            scheduledAt = Instant.now().plusSeconds(60),
            payload = "first"
        )
        val duplicate = JobExecution(
            id = executionId,
            jobId = jobId,
            scheduledAt = Instant.now().plusSeconds(120),
            payload = "second"
        )

        assertTrue(store.saveExecutionIfAbsent(first))
        assertFalse(store.saveExecutionIfAbsent(duplicate))

        val stored = store.getExecution(executionId)
        assertNotNull(stored)
        assertEquals("first", stored?.payload)
        assertEquals(ExecutionStatus.PENDING, stored?.status)
    }

    @Test
    fun `normalizes structured payloads consistently and rejects unsupported payload types`() = runTest {
        val store = createStore()
        val runId = UUID.randomUUID()
        val jobId = "payload-contract-$runId"
        val job = JobDefinition(
            id = jobId,
            handler = {},
            trigger = IntervalTrigger(Duration.ofMinutes(1))
        )
        store.saveJob(job)

        val mutableItems = mutableListOf<Any?>("item-1", 7)
        val mutablePayload = mutableMapOf<String, Any?>(
            "intVal" to 123,
            "doubleVal" to 45.5,
            "boolVal" to true,
            "nullVal" to null,
            "setVal" to linkedSetOf("x", "y"),
            "items" to mutableItems
        )

        val savedExec = JobExecution(
            jobId = jobId,
            scheduledAt = Instant.now().minusSeconds(10),
            payload = mutablePayload
        )
        store.saveExecution(savedExec)

        // Mutating caller map/list after save must not mutate stored state
        mutableItems.add("mutated")
        mutablePayload["injected"] = "should-not-exist"

        @Suppress("UNCHECKED_CAST")
        val reloaded = store.getExecution(savedExec.id)?.payload as Map<String, Any?>
        assertEquals(123L, reloaded["intVal"])
        assertEquals(45.5, reloaded["doubleVal"])
        assertEquals(true, reloaded["boolVal"])
        assertNull(reloaded["nullVal"])
        assertTrue(reloaded.containsKey("nullVal"))
        assertEquals(listOf("x", "y"), reloaded["setVal"])
        assertEquals(listOf("item-1", 7L), reloaded["items"])
        assertFalse(reloaded.containsKey("injected"))

        // completeExecution follow-up also normalizes payload
        assertTrue(store.claimExecution(savedExec.id, "worker-1", Duration.ofMinutes(5)))
        val nextExec = JobExecution(
            jobId = jobId,
            scheduledAt = Instant.now().plusSeconds(60),
            payload = mapOf("attemptCount" to 1)
        )
        assertTrue(
            store.completeExecution(
                id = savedExec.id,
                status = ExecutionStatus.SUCCESS,
                workerId = "worker-1",
                nextExecution = nextExec
            )
        )
        @Suppress("UNCHECKED_CAST")
        val nextReloaded = store.getExecution(nextExec.id)?.payload as Map<String, Any?>
        assertEquals(1L, nextReloaded["attemptCount"])

        // seedInitialExecution also normalizes payload on a fresh job
        val seedJobId = "payload-seed-contract-$runId"
        store.saveJob(job.copy(id = seedJobId))
        val seedExec = JobExecution(
            jobId = seedJobId,
            scheduledAt = Instant.now().minusSeconds(5),
            payload = mapOf("seededCount" to 9)
        )
        assertTrue(store.seedInitialExecution(seedExec))
        @Suppress("UNCHECKED_CAST")
        val seedReloaded = store.getExecution(seedExec.id)?.payload as Map<String, Any?>
        assertEquals(9L, seedReloaded["seededCount"])

        // Unsupported payload types fail fast across all stores
        for (invalidPayload in listOf<Any>(java.util.Date(), mapOf(99 to "non-string-key"), Double.NaN)) {
            try {
                store.saveExecution(
                    JobExecution(
                        jobId = jobId,
                        scheduledAt = Instant.now(),
                        payload = invalidPayload
                    )
                )
                fail("Expected IllegalArgumentException for invalid payload: $invalidPayload")
            } catch (_: IllegalArgumentException) {
                // Expected
            }
        }

        // completeExecution validates follow-up payload up front even when ownership does not match or execution is missing
        for (targetId in listOf(savedExec.id, UUID.randomUUID())) {
            try {
                store.completeExecution(
                    id = targetId,
                    status = ExecutionStatus.SUCCESS,
                    workerId = "wrong-worker",
                    nextExecution = JobExecution(
                        jobId = jobId,
                        scheduledAt = Instant.now().plusSeconds(60),
                        payload = Double.NaN
                    )
                )
                fail("Expected IllegalArgumentException for invalid nextExecution payload (targetId=$targetId)")
            } catch (_: IllegalArgumentException) {
                // Expected
            }
        }

        // seedInitialExecution validates payload up front even when the job is tombstoned
        val tombPayloadJobId = "payload-tombstoned-seed-$runId"
        store.saveJob(job.copy(id = tombPayloadJobId, tombstoned = true, tombstonedAt = Instant.now()))
        try {
            store.seedInitialExecution(
                JobExecution(
                    jobId = tombPayloadJobId,
                    scheduledAt = Instant.now(),
                    payload = Double.NaN
                )
            )
            fail("Expected IllegalArgumentException for invalid payload on tombstoned seedInitialExecution")
        } catch (_: IllegalArgumentException) {
            // Expected
        }

        // replayDeadLetterExecution validates payload up front even when deadLetterId does not exist
        try {
            store.replayDeadLetterExecution(
                deadLetterId = UUID.randomUUID(),
                replayExecution = JobExecution(
                    jobId = jobId,
                    scheduledAt = Instant.now(),
                    payload = Double.NaN
                )
            )
            fail("Expected IllegalArgumentException for invalid payload on missing replayDeadLetterExecution")
        } catch (_: IllegalArgumentException) {
            // Expected
        }
    }
}
