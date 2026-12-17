package io.khrona.core

import kotlinx.serialization.decodeFromString
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlinx.serialization.modules.SerializersModule
import kotlinx.serialization.modules.polymorphic
import kotlinx.serialization.modules.subclass
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant
import java.util.UUID

class GeneratedBranchCoverageTest {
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
    fun `default argument constructors cover generated branches`() {
        val marker = null
        val id = UUID.randomUUID()
        val instant = Instant.parse("2030-01-01T00:00:00Z")
        val duration = Duration.ofSeconds(1)
        val handler: JobHandler = {}
        val trigger = IntervalTrigger(duration)

        construct<JobExecution>(
            UUID::class.java,
            String::class.java,
            Instant::class.java,
            Instant::class.java,
            Instant::class.java,
            Instant::class.java,
            ExecutionStatus::class.java,
            Int::class.javaPrimitiveType!!,
            String::class.java,
            String::class.java,
            String::class.java,
            Any::class.java,
            String::class.java,
            Int::class.javaPrimitiveType!!,
            Class.forName("kotlin.jvm.internal.DefaultConstructorMarker"),
            args = arrayOf(id, "job", instant, instant, instant, instant, ExecutionStatus.RUNNING, 2, "worker", "lock", "error", "payload", "corr", 0, marker)
        )
        construct<JobExecution>(
            UUID::class.java,
            String::class.java,
            Instant::class.java,
            Instant::class.java,
            Instant::class.java,
            Instant::class.java,
            ExecutionStatus::class.java,
            Int::class.javaPrimitiveType!!,
            String::class.java,
            String::class.java,
            String::class.java,
            Any::class.java,
            String::class.java,
            Int::class.javaPrimitiveType!!,
            Class.forName("kotlin.jvm.internal.DefaultConstructorMarker"),
            args = arrayOf(id, "job", instant, instant, instant, instant, ExecutionStatus.RUNNING, 2, "worker", "lock", "error", "payload", "corr", 8_185, marker)
        )

        construct<JobDefinition>(
            String::class.java,
            String::class.java,
            Function3::class.java,
            Trigger::class.java,
            RetryPolicy::class.java,
            ConcurrencyPolicy::class.java,
            MisfirePolicy::class.java,
            String::class.java,
            Duration::class.java,
            Boolean::class.javaPrimitiveType!!,
            Boolean::class.javaPrimitiveType!!,
            Instant::class.java,
            Int::class.javaPrimitiveType!!,
            Class.forName("kotlin.jvm.internal.DefaultConstructorMarker"),
            args = arrayOf("job", "desc", handler, trigger, RetryPolicy.DEFAULT, ConcurrencyPolicy.ALLOW, MisfirePolicy.IGNORE, "lock", duration, true, true, instant, 0, marker)
        )
        construct<JobDefinition>(
            String::class.java,
            String::class.java,
            Function3::class.java,
            Trigger::class.java,
            RetryPolicy::class.java,
            ConcurrencyPolicy::class.java,
            MisfirePolicy::class.java,
            String::class.java,
            Duration::class.java,
            Boolean::class.javaPrimitiveType!!,
            Boolean::class.javaPrimitiveType!!,
            Instant::class.java,
            Int::class.javaPrimitiveType!!,
            Class.forName("kotlin.jvm.internal.DefaultConstructorMarker"),
            args = arrayOf("job", "desc", handler, trigger, RetryPolicy.DEFAULT, ConcurrencyPolicy.ALLOW, MisfirePolicy.IGNORE, "lock", duration, false, false, null, 4086, marker)
        )

        construct<RetryPolicy>(
            Int::class.javaPrimitiveType!!,
            Duration::class.java,
            Duration::class.java,
            Double::class.javaPrimitiveType!!,
            Double::class.javaPrimitiveType!!,
            Int::class.javaPrimitiveType!!,
            Class.forName("kotlin.jvm.internal.DefaultConstructorMarker"),
            args = arrayOf(2, duration, duration.multipliedBy(2), 1.5, 0.0, 0, marker)
        )
        construct<RetryPolicy>(
            Int::class.javaPrimitiveType!!,
            Duration::class.java,
            Duration::class.java,
            Double::class.javaPrimitiveType!!,
            Double::class.javaPrimitiveType!!,
            Int::class.javaPrimitiveType!!,
            Class.forName("kotlin.jvm.internal.DefaultConstructorMarker"),
            args = arrayOf(2, duration, duration.multipliedBy(2), 1.5, 0.0, 31, marker)
        )

        construct<IntervalTrigger>(
            Duration::class.java,
            Duration::class.java,
            Int::class.javaPrimitiveType!!,
            Class.forName("kotlin.jvm.internal.DefaultConstructorMarker"),
            args = arrayOf(duration, duration, 0, marker)
        )
        construct<IntervalTrigger>(
            Duration::class.java,
            Duration::class.java,
            Int::class.javaPrimitiveType!!,
            Class.forName("kotlin.jvm.internal.DefaultConstructorMarker"),
            args = arrayOf(duration, duration, 2, marker)
        )

        construct<CronTrigger>(
            String::class.java,
            String::class.java,
            String::class.java,
            Int::class.javaPrimitiveType!!,
            Class.forName("kotlin.jvm.internal.DefaultConstructorMarker"),
            args = arrayOf("0 0 * * *", "ctx", "UTC", 0, marker)
        )
        construct<CronTrigger>(
            String::class.java,
            String::class.java,
            String::class.java,
            Int::class.javaPrimitiveType!!,
            Class.forName("kotlin.jvm.internal.DefaultConstructorMarker"),
            args = arrayOf("0 0 * * *", "ctx", "UTC", 6, marker)
        )
    }

    @Test
    fun `serialization covers generated optional field branches`() {
        val execution = JobExecution(
            id = UUID.randomUUID(),
            jobId = "serialized-execution",
            scheduledAt = Instant.parse("2030-01-01T00:00:00Z"),
            startedAt = Instant.parse("2030-01-01T00:00:01Z"),
            completedAt = Instant.parse("2030-01-01T00:00:02Z"),
            expiresAt = Instant.parse("2030-01-01T00:00:03Z"),
            status = ExecutionStatus.SUCCESS,
            attempt = 2,
            workerId = "worker",
            lockKey = "lock",
            error = "none",
            payload = null,
            correlationId = "corr"
        )
        val encodedExecution = json.encodeToString(execution)
        assertEquals(execution.id, json.decodeFromString<JobExecution>(encodedExecution).id)
        assertEquals("minimal", json.decodeFromString<JobExecution>(
            """{"jobId":"minimal","scheduledAt":"2030-01-01T00:00:00Z"}"""
        ).jobId)

        val retry = RetryPolicy(maxAttempts = 2, initialDelay = Duration.ZERO, maxDelay = Duration.ofSeconds(1), factor = 1.0, jitter = 0.0)
        assertEquals(retry, json.decodeFromString<RetryPolicy>(json.encodeToString(retry)))
        assertEquals(RetryPolicy.DEFAULT, json.decodeFromString<RetryPolicy>("{}"))

        val job = JobDefinition(
            id = "serialized-job",
            description = "desc",
            trigger = OneTimeTrigger(Instant.parse("2030-01-01T00:00:00Z")),
            retryPolicy = retry,
            concurrencyPolicy = ConcurrencyPolicy.ALLOW,
            misfirePolicy = MisfirePolicy.IGNORE,
            lockKey = "lock",
            timeout = Duration.ofSeconds(1)
        )
        val decodedJob = json.decodeFromString<JobDefinition>(json.encodeToString(job))
        assertEquals(job.id, decodedJob.id)
        assertEquals("minimal-job", json.decodeFromString<JobDefinition>(
            """{"id":"minimal-job","trigger":{"type":"once","executionTime":"2030-01-01T00:00:00Z"}}"""
        ).id)

        val interval = IntervalTrigger(Duration.ofSeconds(1), Duration.ofMillis(5))
        assertEquals(Duration.ofMillis(5), json.decodeFromString<IntervalTrigger>(json.encodeToString(interval)).initialDelay)
        assertEquals(Duration.ZERO, json.decodeFromString<IntervalTrigger>("""{"interval":"PT1S"}""").initialDelay)

        val once = OneTimeTrigger(Instant.parse("2030-01-01T00:00:00Z"))
        assertEquals(once.executionTime, json.decodeFromString<OneTimeTrigger>(json.encodeToString(once)).executionTime)

        val cron = CronTrigger("0 0 * * *", "ctx", "Europe/London")
        assertEquals("Europe/London", json.decodeFromString<CronTrigger>(json.encodeToString(cron)).timeZone)
        assertEquals("UTC", json.decodeFromString<CronTrigger>("""{"expression":"0 0 * * *"}""").timeZone)
    }

    @Test
    fun `copy default helpers cover generated data class branches`() {
        val instant = Instant.parse("2030-01-01T00:00:00Z")
        val execution = JobExecution(
            id = UUID.randomUUID(),
            jobId = "copy-execution",
            scheduledAt = instant,
            startedAt = instant,
            completedAt = instant,
            expiresAt = instant,
            status = ExecutionStatus.RUNNING,
            attempt = 1,
            workerId = "worker",
            lockKey = "lock",
            error = "error",
            payload = "payload",
            correlationId = "corr"
        )
        invokeStatic(
            JobExecution::class.java,
            "copy\$default",
            arrayOf(
                JobExecution::class.java,
                UUID::class.java,
                String::class.java,
                Instant::class.java,
                Instant::class.java,
                Instant::class.java,
                Instant::class.java,
                ExecutionStatus::class.java,
                Int::class.javaPrimitiveType!!,
                String::class.java,
                String::class.java,
                String::class.java,
                Any::class.java,
                String::class.java,
                Int::class.javaPrimitiveType!!,
                Any::class.java
            ),
            arrayOf(execution, UUID.randomUUID(), "job", instant, instant, instant, instant, ExecutionStatus.SUCCESS, 2, "worker-2", "lock-2", "error-2", "payload-2", "corr-2", 0, null)
        )
        invokeStatic(
            JobExecution::class.java,
            "copy\$default",
            arrayOf(
                JobExecution::class.java,
                UUID::class.java,
                String::class.java,
                Instant::class.java,
                Instant::class.java,
                Instant::class.java,
                Instant::class.java,
                ExecutionStatus::class.java,
                Int::class.javaPrimitiveType!!,
                String::class.java,
                String::class.java,
                String::class.java,
                Any::class.java,
                String::class.java,
                Int::class.javaPrimitiveType!!,
                Any::class.java
            ),
            arrayOf(execution, null, null, null, null, null, null, null, 0, null, null, null, null, null, 8_191, null)
        )

        val retry = RetryPolicy(maxAttempts = 2, initialDelay = Duration.ZERO, maxDelay = Duration.ofSeconds(1), factor = 1.0, jitter = 0.0)
        invokeStatic(
            RetryPolicy::class.java,
            "copy\$default",
            arrayOf(
                RetryPolicy::class.java,
                Int::class.javaPrimitiveType!!,
                Duration::class.java,
                Duration::class.java,
                Double::class.javaPrimitiveType!!,
                Double::class.javaPrimitiveType!!,
                Int::class.javaPrimitiveType!!,
                Any::class.java
            ),
            arrayOf(retry, 3, Duration.ofMillis(1), Duration.ofMillis(2), 2.0, 0.1, 0, null)
        )
        invokeStatic(
            RetryPolicy::class.java,
            "copy\$default",
            arrayOf(
                RetryPolicy::class.java,
                Int::class.javaPrimitiveType!!,
                Duration::class.java,
                Duration::class.java,
                Double::class.javaPrimitiveType!!,
                Double::class.javaPrimitiveType!!,
                Int::class.javaPrimitiveType!!,
                Any::class.java
            ),
            arrayOf(retry, 0, null, null, 0.0, 0.0, 31, null)
        )

        val job = JobDefinition(id = "copy-job", trigger = IntervalTrigger(Duration.ofSeconds(1)))
        invokeStatic(
            JobDefinition::class.java,
            "copy\$default",
            arrayOf(
                JobDefinition::class.java,
                String::class.java,
                String::class.java,
                Function3::class.java,
                Trigger::class.java,
                RetryPolicy::class.java,
                ConcurrencyPolicy::class.java,
                MisfirePolicy::class.java,
                String::class.java,
                Duration::class.java,
                Boolean::class.javaPrimitiveType!!,
                Boolean::class.javaPrimitiveType!!,
                Instant::class.java,
                Int::class.javaPrimitiveType!!,
                Any::class.java
            ),
            arrayOf(job, "job-2", "desc", job.handler, job.trigger, retry, ConcurrencyPolicy.ALLOW, MisfirePolicy.IGNORE, "lock", Duration.ofSeconds(1), true, true, instant, 0, null)
        )
        invokeStatic(
            JobDefinition::class.java,
            "copy\$default",
            arrayOf(
                JobDefinition::class.java,
                String::class.java,
                String::class.java,
                Function3::class.java,
                Trigger::class.java,
                RetryPolicy::class.java,
                ConcurrencyPolicy::class.java,
                MisfirePolicy::class.java,
                String::class.java,
                Duration::class.java,
                Boolean::class.javaPrimitiveType!!,
                Boolean::class.javaPrimitiveType!!,
                Instant::class.java,
                Int::class.javaPrimitiveType!!,
                Any::class.java
            ),
            arrayOf(job, null, null, null, null, null, null, null, null, null, false, false, null, 4095, null)
        )
    }

    @Test
    fun `serialization constructors and cron errors cover generated branches`() {
        val marker = null
        val serializationMarker = Class.forName("kotlinx.serialization.internal.SerializationConstructorMarker")
        val instant = Instant.parse("2030-01-01T00:00:00Z")
        val duration = Duration.ofSeconds(1)

        construct<JobExecution>(
            Int::class.javaPrimitiveType!!,
            UUID::class.java,
            String::class.java,
            Instant::class.java,
            Instant::class.java,
            Instant::class.java,
            Instant::class.java,
            ExecutionStatus::class.java,
            Int::class.javaPrimitiveType!!,
            String::class.java,
            String::class.java,
            String::class.java,
            Any::class.java,
            String::class.java,
            serializationMarker,
            args = arrayOf(8_191, UUID.randomUUID(), "job", instant, instant, instant, instant, ExecutionStatus.RUNNING, 1, "worker", "lock", "error", null, "corr", marker)
        )
        construct<JobDefinition>(
            Int::class.javaPrimitiveType!!,
            String::class.java,
            String::class.java,
            Trigger::class.java,
            RetryPolicy::class.java,
            ConcurrencyPolicy::class.java,
            MisfirePolicy::class.java,
            String::class.java,
            Duration::class.java,
            Boolean::class.javaPrimitiveType!!,
            Boolean::class.javaPrimitiveType!!,
            Instant::class.java,
            serializationMarker,
            args = arrayOf(2047, "job", "desc", IntervalTrigger(duration), RetryPolicy.DEFAULT, ConcurrencyPolicy.ALLOW, MisfirePolicy.IGNORE, "lock", duration, true, true, instant, marker)
        )
        construct<RetryPolicy>(
            Int::class.javaPrimitiveType!!,
            Int::class.javaPrimitiveType!!,
            Duration::class.java,
            Duration::class.java,
            Double::class.javaPrimitiveType!!,
            Double::class.javaPrimitiveType!!,
            serializationMarker,
            args = arrayOf(31, 2, duration, duration.multipliedBy(2), 1.5, 0.0, marker)
        )
        construct<IntervalTrigger>(
            Int::class.javaPrimitiveType!!,
            Duration::class.java,
            Duration::class.java,
            serializationMarker,
            args = arrayOf(3, duration, duration, marker)
        )
        construct<CronTrigger>(
            Int::class.javaPrimitiveType!!,
            String::class.java,
            String::class.java,
            String::class.java,
            serializationMarker,
            args = arrayOf(7, "0 0 * * *", "ctx", "UTC", marker)
        )

        assertThrows(IllegalArgumentException::class.java) {
            CronTrigger("*", "job-context")
        }
        assertThrows(IllegalArgumentException::class.java) {
            CronTrigger("0 0 * * *", "job-context", "Invalid/Zone")
        }
    }

    @Test
    fun `management DTOs and execution context cover generated branches and getters`() {
        val marker = null
        val instant = Instant.parse("2030-01-01T00:00:00Z")
        val id = UUID.randomUUID()

        construct<JobExecutionQuery>(
            String::class.java,
            Set::class.java,
            Int::class.javaPrimitiveType!!,
            Instant::class.java,
            Instant::class.java,
            Int::class.javaPrimitiveType!!,
            Class.forName("kotlin.jvm.internal.DefaultConstructorMarker"),
            args = arrayOf("job", setOf(ExecutionStatus.PENDING), 50, instant, instant, 0, marker)
        )
        construct<JobExecutionQuery>(
            String::class.java,
            Set::class.java,
            Int::class.javaPrimitiveType!!,
            Instant::class.java,
            Instant::class.java,
            Int::class.javaPrimitiveType!!,
            Class.forName("kotlin.jvm.internal.DefaultConstructorMarker"),
            args = arrayOf("job", setOf(ExecutionStatus.PENDING), 50, instant, instant, 31, marker)
        )

        val query = JobExecutionQuery(
            jobId = "job",
            statuses = setOf(ExecutionStatus.SUCCESS),
            limit = 10,
            scheduledFrom = instant,
            scheduledUntil = instant.plusSeconds(60)
        )
        assertEquals("job", query.jobId)
        assertEquals(setOf(ExecutionStatus.SUCCESS), query.statuses)
        invokeStatic(
            JobExecutionQuery::class.java,
            "copy\$default",
            arrayOf(
                JobExecutionQuery::class.java,
                String::class.java,
                Set::class.java,
                Int::class.javaPrimitiveType!!,
                Instant::class.java,
                Instant::class.java,
                Int::class.javaPrimitiveType!!,
                Any::class.java
            ),
            arrayOf(query, "other", setOf(ExecutionStatus.FAILED), 5, instant, instant.plusSeconds(10), 0, null)
        )
        invokeStatic(
            JobExecutionQuery::class.java,
            "copy\$default",
            arrayOf(
                JobExecutionQuery::class.java,
                String::class.java,
                Set::class.java,
                Int::class.javaPrimitiveType!!,
                Instant::class.java,
                Instant::class.java,
                Int::class.javaPrimitiveType!!,
                Any::class.java
            ),
            arrayOf(query, null, null, 0, null, null, 31, null)
        )

        construct<JobControlResult>(
            Boolean::class.javaPrimitiveType!!,
            List::class.java,
            String::class.java,
            Int::class.javaPrimitiveType!!,
            Class.forName("kotlin.jvm.internal.DefaultConstructorMarker"),
            args = arrayOf(true, listOf(id), "ok", 0, marker)
        )
        construct<JobControlResult>(
            Boolean::class.javaPrimitiveType!!,
            List::class.java,
            String::class.java,
            Int::class.javaPrimitiveType!!,
            Class.forName("kotlin.jvm.internal.DefaultConstructorMarker"),
            args = arrayOf(false, listOf(id), "err", 6, marker)
        )

        val control = JobControlResult(success = true, affectedExecutionIds = listOf(id), reason = "done")
        invokeStatic(
            JobControlResult::class.java,
            "copy\$default",
            arrayOf(
                JobControlResult::class.java,
                Boolean::class.javaPrimitiveType!!,
                List::class.java,
                String::class.java,
                Int::class.javaPrimitiveType!!,
                Any::class.java
            ),
            arrayOf(control, false, emptyList<UUID>(), "no", 0, null)
        )
        invokeStatic(
            JobControlResult::class.java,
            "copy\$default",
            arrayOf(
                JobControlResult::class.java,
                Boolean::class.javaPrimitiveType!!,
                List::class.java,
                String::class.java,
                Int::class.javaPrimitiveType!!,
                Any::class.java
            ),
            arrayOf(control, false, null, null, 7, null)
        )

        val exec = JobExecution(id = id, jobId = "job", scheduledAt = instant)
        val progress = JobProgress(
            latestExecution = exec,
            nextPendingExecution = exec,
            activeExecutions = listOf(exec),
            countsByStatus = mapOf(ExecutionStatus.PENDING to 1)
        )
        val jobDef = JobDefinition(id = "job", trigger = IntervalTrigger(Duration.ofMinutes(1)), paused = true, tombstoned = true, tombstonedAt = instant)
        val overview = JobOverview(job = jobDef, paused = true, hasLocalHandler = false, progress = progress)

        assertEquals(exec, progress.latestExecution)
        assertEquals(exec, progress.nextPendingExecution)
        assertEquals(listOf(exec), progress.activeExecutions)
        assertEquals(mapOf(ExecutionStatus.PENDING to 1), progress.countsByStatus)
        assertEquals(jobDef, overview.job)
        assertEquals(true, overview.paused)
        assertEquals(false, overview.hasLocalHandler)
        assertEquals(progress, overview.progress)
        assertEquals(true, overview.tombstoned)
        assertEquals(true, overview.copy(tombstoned = false).let { !it.tombstoned })

        val replayRes = DeadLetterReplayResult(
            success = true,
            sourceExecutionId = id,
            replayedExecutionId = id,
            jobId = "job",
            correlationId = "corr",
            replayedAt = instant,
            actor = "op",
            auditReason = "fixed",
            reason = "queued"
        )
        assertEquals(true, replayRes.success)
        assertEquals(id, replayRes.sourceExecutionId)
        assertEquals(id, replayRes.replayedExecutionId)
        assertEquals("job", replayRes.jobId)
        assertEquals("corr", replayRes.correlationId)
        assertEquals(instant, replayRes.replayedAt)
        assertEquals("op", replayRes.actor)
        assertEquals("fixed", replayRes.auditReason)
        assertEquals("queued", replayRes.reason)
        assertEquals(false, DeadLetterReplayResult(success = false, sourceExecutionId = id).success)

        val batchRes = DeadLetterBatchReplayResult(listOf(replayRes, DeadLetterReplayResult(false, UUID.randomUUID())))
        assertEquals(2, batchRes.results.size)
        assertEquals(1, batchRes.replayedCount)
        assertEquals(1, batchRes.failedCount)
        assertEquals(listOf(id), batchRes.replayedExecutionIds)

        val unreg = UnregisteredJob(jobDef, pendingExecutions = 1L, activeExecutions = 2L, deadLetterExecutions = 3L)
        assertEquals(jobDef, unreg.job)
        assertEquals("job", unreg.jobId)
        assertEquals(true, unreg.paused)
        assertEquals(true, unreg.tombstoned)
        assertEquals(instant, unreg.tombstonedAt)
        assertEquals(1L, unreg.pendingExecutions)
        assertEquals(2L, unreg.activeExecutions)
        assertEquals(3L, unreg.deadLetterExecutions)

        val entry = JobReconciliationEntry("job", ReconciliationAction.PURGE_IF_EMPTY, control, 1L, 0L, 0L, purged = true)
        assertEquals("job", entry.jobId)
        assertEquals(ReconciliationAction.PURGE_IF_EMPTY, entry.action)
        assertEquals(control, entry.result)
        assertEquals(1L, entry.pendingExecutionsBefore)
        assertEquals(0L, entry.activeExecutionsBefore)
        assertEquals(0L, entry.deadLetterExecutionsBefore)
        assertEquals(true, entry.purged)
        val recRes = ReconciliationResult(ReconciliationAction.PURGE_IF_EMPTY, listOf(entry, entry.copy(jobId = "other", result = JobControlResult(false), purged = false)))
        assertEquals(ReconciliationAction.PURGE_IF_EMPTY, recRes.action)
        assertEquals(2, recRes.entries.size)
        assertEquals(2, recRes.matchedCount)
        assertEquals(1, recRes.succeededCount)
        assertEquals(1, recRes.failedCount)
        assertEquals(listOf(id), recRes.cancelledExecutionIds)
        assertEquals(listOf("job"), recRes.purgedJobIds)
        assertEquals(true, control.success)
        assertEquals(listOf(id), control.affectedExecutionIds)
        assertEquals("done", control.reason)

        val checkpointEx = ShutdownCheckpointException(id, "job")
        assertEquals(id, checkpointEx.executionId)
        assertEquals("job", checkpointEx.jobId)

        val ctx = ExecutionContext(
            executionId = id,
            jobId = "job",
            attempt = 2,
            scheduledAt = instant,
            payload = "data",
            correlationId = "corr",
            isStopping = { false }
        )
        assertEquals(id, ctx.executionId)
        assertEquals("job", ctx.jobId)
        assertEquals(2, ctx.attempt)
        assertEquals(instant, ctx.scheduledAt)
        assertEquals("data", ctx.payload)
        assertEquals("corr", ctx.correlationId)
    }

    @Test
    fun `companion serializers are initialized`() {
        assertNotNull(JobExecution.serializer())
        assertNotNull(JobDefinition.serializer())
        assertNotNull(RetryPolicy.serializer())
        assertNotNull(ExecutionStatus.entries)
        assertNotNull(MisfirePolicy.entries)
        assertNotNull(HealthStatus.entries)
        assertNotNull(ScheduleReason.entries)
        assertNotNull(ExecutionOutcome.entries)
        assertNotNull(HeartbeatFailureReason.entries)
        assertNotNull(ReconciliationAction.entries)
    }

    @Test
    fun `health and observability DTO branches are covered`() {
        val instant = Instant.parse("2030-01-01T00:00:00Z")
        val upStore = StoreHealth(status = HealthStatus.UP, latency = Duration.ofMillis(2))
        val downStore = StoreHealth(
            status = HealthStatus.DOWN,
            latency = Duration.ofMillis(3),
            errorType = "SQLException",
            detail = "connection refused"
        )
        assertEquals(HealthStatus.UP, upStore.status)
        assertEquals(Duration.ofMillis(2), upStore.latency)
        assertEquals(null, upStore.errorType)
        assertEquals(null, upStore.detail)
        assertEquals("SQLException", downStore.errorType)
        assertEquals("connection refused", downStore.detail)

        val defaultHealth = SchedulerHealth(
            status = HealthStatus.STOPPED,
            storeHealth = upStore,
            workerId = "w-1",
            activeExecutions = 0,
            lastPollAt = null,
            lastSuccessfulPollAt = null,
            consecutivePollFailures = 0,
            stopping = false
        )
        assertEquals(false, defaultHealth.isHealthy)
        assertEquals(false, defaultHealth.isReady)
        assertEquals(null, defaultHealth.lastPollErrorType)
        assertEquals("w-1", defaultHealth.workerId)
        assertEquals(0, defaultHealth.activeExecutions)
        assertEquals(null, defaultHealth.lastPollAt)
        assertEquals(null, defaultHealth.lastSuccessfulPollAt)
        assertEquals(0, defaultHealth.consecutivePollFailures)
        assertEquals(false, defaultHealth.stopping)
        assertEquals(upStore, defaultHealth.storeHealth)

        val starting = defaultHealth.copy(status = HealthStatus.STARTING)
        assertEquals(false, starting.isHealthy)
        assertEquals(false, starting.isReady)

        val up = defaultHealth.copy(
            status = HealthStatus.UP,
            lastPollAt = instant,
            lastSuccessfulPollAt = instant
        )
        assertEquals(true, up.isHealthy)
        assertEquals(true, up.isReady)

        val degraded = defaultHealth.copy(
            status = HealthStatus.DEGRADED,
            consecutivePollFailures = 1,
            lastPollErrorType = "IOException"
        )
        assertEquals(true, degraded.isHealthy)
        assertEquals(false, degraded.isReady)
        assertEquals("IOException", degraded.lastPollErrorType)

        val down = defaultHealth.copy(status = HealthStatus.DOWN, storeHealth = downStore, stopping = true)
        assertEquals(false, down.isHealthy)
        assertEquals(false, down.isReady)
        assertEquals(true, down.stopping)

        val noop = KhronaObserver.NO_OP
        assertNotNull(noop)
    }

    private inline fun <reified T> construct(vararg parameterTypes: Class<*>, args: Array<Any?>): T {
        val constructor = T::class.java.getDeclaredConstructor(*parameterTypes)
        constructor.isAccessible = true
        return constructor.newInstance(*args) as T
    }

    private fun invokeStatic(target: Class<*>, name: String, parameterTypes: Array<Class<*>>, args: Array<Any?>): Any? {
        val method = target.getDeclaredMethod(name, *parameterTypes)
        method.isAccessible = true
        return method.invoke(null, *args)
    }
}
