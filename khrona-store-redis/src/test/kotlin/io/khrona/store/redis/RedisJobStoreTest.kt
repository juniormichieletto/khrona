package io.khrona.store.redis

import io.khrona.core.JobStore
import io.khrona.core.ExecutionStatus
import io.khrona.core.IntervalTrigger
import io.khrona.core.JobDefinition
import io.khrona.core.JobExecution
import io.khrona.core.testing.JobStoreContract
import io.lettuce.core.RedisClient
import io.lettuce.core.event.command.CommandListener
import io.lettuce.core.event.command.CommandStartedEvent
import io.lettuce.core.event.command.CommandSucceededEvent
import io.lettuce.core.protocol.CommandType
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.AfterEach
import org.testcontainers.containers.GenericContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.utility.DockerImageName
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

@Testcontainers
class RedisJobStoreTest : JobStoreContract {
    private val stores = mutableListOf<RedisJobStore>()
    private val clients = mutableListOf<RedisClient>()

    companion object {
        @Container
        val redis = GenericContainer<Nothing>(DockerImageName.parse("redis:7-alpine")).apply {
            withCreateContainerCmdModifier { command ->
                command.withName("khrona-redis-test")
            }
            withExposedPorts(6379)
        }
    }

    override fun createStore(): JobStore {
        val store = RedisJobStore(redisUri(), namespace = "khrona-test-${UUID.randomUUID()}")
        stores.add(store)
        return store
    }

    @Test
    fun `isolates jobs and executions by namespace`() = runTest {
        val namespace = "namespace-isolation-${UUID.randomUUID()}"
        val firstStore = RedisJobStore(redisUri(), namespace = "$namespace-a")
        val secondStore = RedisJobStore(redisUri(), namespace = "$namespace-b")
        stores.add(firstStore)
        stores.add(secondStore)
        val firstExecution = JobExecution(jobId = "shared-job-id", scheduledAt = Instant.now().minusSeconds(1))
        val secondExecution = JobExecution(jobId = "shared-job-id", scheduledAt = Instant.now().minusSeconds(1))

        firstStore.saveExecution(firstExecution)
        secondStore.saveExecution(secondExecution)

        assertEquals(firstExecution.id, firstStore.getExecution(firstExecution.id)?.id)
        assertEquals(secondExecution.id, secondStore.getExecution(secondExecution.id)?.id)
        assertFalse(secondStore.listEligibleExecutions(Instant.now()).any { it.id == firstExecution.id })
        assertFalse(firstStore.listEligibleExecutions(Instant.now()).any { it.id == secondExecution.id })
    }

    @Test
    fun `supports explicit redis job store config`() = runTest {
        val namespace = "configured-store-${UUID.randomUUID()}"
        val store = RedisJobStore(
            RedisJobStoreConfig(
                redisUri = redisUri(),
                namespace = namespace,
                commandTimeout = Duration.ofSeconds(2),
                autoReconnect = true,
                requestQueueSize = 128,
                shutdownQuietPeriod = Duration.ZERO,
                shutdownTimeout = Duration.ofSeconds(1)
            )
        )
        stores.add(store)
        val execution = JobExecution(jobId = "configured-store-job", scheduledAt = Instant.now())

        store.saveExecution(execution)

        assertEquals(execution.id, store.getExecution(execution.id)?.id)
    }

    @Test
    fun `supports shared redis client constructor without owning client shutdown`() = runTest {
        val client = RedisClient.create(redisUri())
        val store = RedisJobStore(client, namespace = "shared-client-${UUID.randomUUID()}")
        stores.add(store)
        val execution = JobExecution(jobId = "shared-client-job", scheduledAt = Instant.now())

        store.saveExecution(execution)
        store.close()

        client.connect().use { connection ->
            assertTrue(connection.sync().ping().equals("PONG", ignoreCase = true))
        }
        client.shutdown()
        stores.remove(store)
    }

    @Test
    fun `redis oom exception exposes message and cause`() {
        val cause = RuntimeException("OOM simulated")
        val exception = KhronaRedisOomException("Redis OOM", cause)

        assertEquals("Redis OOM", exception.message)
        assertEquals(cause, exception.cause)
    }

    @Test
    fun `rejects invalid redis job store config`() {
        assertThrows(IllegalArgumentException::class.java) {
            RedisJobStoreConfig(redisUri = "", namespace = "khrona")
        }
        assertThrows(IllegalArgumentException::class.java) {
            RedisJobStoreConfig(redisUri = redisUri(), namespace = "")
        }
        assertThrows(IllegalArgumentException::class.java) {
            RedisJobStoreConfig(redisUri = redisUri(), commandTimeout = Duration.ZERO)
        }
        assertThrows(IllegalArgumentException::class.java) {
            RedisJobStoreConfig(redisUri = redisUri(), commandTimeout = Duration.ofMillis(-1))
        }
        assertThrows(IllegalArgumentException::class.java) {
            RedisJobStoreConfig(redisUri = redisUri(), requestQueueSize = 0)
        }
        assertThrows(IllegalArgumentException::class.java) {
            RedisJobStoreConfig(redisUri = redisUri(), shutdownQuietPeriod = Duration.ofMillis(-1))
        }
        assertThrows(IllegalArgumentException::class.java) {
            RedisJobStoreConfig(redisUri = redisUri(), shutdownTimeout = Duration.ZERO)
        }
        assertThrows(IllegalArgumentException::class.java) {
            RedisJobStoreConfig(redisUri = redisUri(), shutdownTimeout = Duration.ofMillis(-1))
        }
    }

    @Test
    fun `claim ignores stale redis claim lock when execution state is pending`() = runTest {
        val namespace = "stale-claim-lock-${UUID.randomUUID()}"
        val store = RedisJobStore(redisUri(), namespace = namespace)
        stores.add(store)
        val execution = JobExecution(jobId = "stale-lock-job", scheduledAt = Instant.now())
        store.saveExecution(execution)

        RedisClient.create(redisUri()).use { client ->
            client.connect().use { connection ->
                connection.sync().set("$namespace:claim-locks:${execution.id}", "stale-worker")
            }
        }

        assertTrue(store.claimExecution(execution.id, "worker-1", Duration.ofMinutes(5)))
        assertEquals("worker-1", store.getExecution(execution.id)?.workerId)
    }

    @Test
    fun `heartbeat updates claimed index score`() = runTest {
        val namespace = "heartbeat-score-${UUID.randomUUID()}"
        val store = RedisJobStore(redisUri(), namespace = namespace)
        stores.add(store)
        val execution = JobExecution(jobId = "heartbeat-score-job", scheduledAt = Instant.now())
        store.saveExecution(execution)

        assertTrue(store.claimExecution(execution.id, "worker-1", Duration.ofMillis(100)))
        val firstScore = redisScore(namespace, "claimed", execution.id)

        assertTrue(store.heartbeat(execution.id, "worker-1", Duration.ofMinutes(5)))
        val secondScore = redisScore(namespace, "claimed", execution.id)

        assertTrue(secondScore > firstScore)
    }

    @Test
    fun `heartbeat cannot restore an execution superseded after it reads active status`() = runTest {
        val namespace = "heartbeat-supersede-race-${UUID.randomUUID()}"
        val heartbeatReachedCommit = CountDownLatch(1)
        val allowHeartbeatCommit = CountDownLatch(1)
        val interceptHeartbeatRead = AtomicBoolean(false)
        fun pauseHeartbeatAtRedis() {
            if (interceptHeartbeatRead.compareAndSet(true, false)) {
                heartbeatReachedCommit.countDown()
                check(allowHeartbeatCommit.await(5, TimeUnit.SECONDS))
            }
        }
        val client = RedisClient.create(redisUri())
        clients.add(client)
        client.addListener(object : CommandListener {
            override fun commandStarted(event: CommandStartedEvent) {
                if (event.command.type == CommandType.EVAL) {
                    pauseHeartbeatAtRedis()
                }
            }

            override fun commandSucceeded(event: CommandSucceededEvent) {
                if (interceptHeartbeatRead.get() && event.command.type == CommandType.HGET) {
                    pauseHeartbeatAtRedis()
                }
            }
        })
        val store = RedisJobStore(client, namespace = namespace)
        val supersedingStore = RedisJobStore(redisUri(), namespace = namespace)
        stores.add(store)
        stores.add(supersedingStore)
        val execution = JobExecution(
            jobId = "heartbeat-supersede-job",
            scheduledAt = Instant.now(),
            lockKey = "heartbeat-supersede-lock"
        )
        store.saveExecution(execution)
        assertTrue(store.claimExecution(execution.id, "old-worker", Duration.ofMinutes(1)))

        interceptHeartbeatRead.set(true)
        val heartbeat = async(Dispatchers.IO) {
            store.heartbeat(execution.id, "old-worker", Duration.ofMinutes(1))
        }
        try {
            assertTrue(heartbeatReachedCommit.await(5, TimeUnit.SECONDS))
            assertEquals(listOf(execution.id), supersedingStore.supersedeExecutionsByLockKey(execution.lockKey!!))
        } finally {
            allowHeartbeatCommit.countDown()
        }

        assertFalse(heartbeat.await(), "A heartbeat must fail after another worker supersedes the execution")
        assertEquals(ExecutionStatus.SUPERSEDED, store.getExecution(execution.id)?.status)
        assertFalse(store.isLockHeld(execution.lockKey!!))
    }

    @Test
    fun `running transition must preserve a concurrent heartbeat renewal`() = runTest {
        val namespace = "transition-review-${UUID.randomUUID()}"
        val paused = CountDownLatch(1)
        val resume = CountDownLatch(1)
        val intercept = AtomicBoolean(false)
        val client = RedisClient.create(redisUri())
        clients.add(client)
        client.addListener(object : CommandListener {
            override fun commandStarted(event: CommandStartedEvent) {
                if (event.command.type == CommandType.EVAL && intercept.compareAndSet(true, false)) {
                    paused.countDown()
                    check(resume.await(10, TimeUnit.SECONDS))
                }
            }
        })
        val store = RedisJobStore(client, namespace = namespace)
        val observer = RedisJobStore(redisUri(), namespace = namespace)
        stores.add(store)
        stores.add(observer)

        val execution = JobExecution(jobId = "transition-review", scheduledAt = Instant.now())
        store.saveExecution(execution)
        assertTrue(store.claimExecution(execution.id, "worker", Duration.ofSeconds(2)))
        val originalExpiry = observer.getExecution(execution.id)!!.expiresAt!!
        intercept.set(true)
        val transition = async(Dispatchers.IO) {
            store.updateExecutionStatus(execution.id, ExecutionStatus.RUNNING)
        }
        try {
            assertTrue(paused.await(5, TimeUnit.SECONDS))
            assertTrue(observer.heartbeat(execution.id, "worker", Duration.ofMinutes(1)))
        } finally {
            resume.countDown()
        }
        transition.await()
        val stored = observer.getExecution(execution.id)!!
        assertEquals(ExecutionStatus.RUNNING, stored.status)
        assertTrue(stored.expiresAt!!.isAfter(originalExpiry.plusSeconds(30)))
        withContext(Dispatchers.IO) {
            Thread.sleep(Duration.between(Instant.now(), originalExpiry).toMillis().coerceAtLeast(0) + 100)
        }
        assertTrue(Instant.now().isBefore(stored.expiresAt))
        val renewed = observer.heartbeat(execution.id, "worker", Duration.ofMinutes(1))
        assertTrue(renewed, "The same owner must be able to renew its unexpired lease after changing status")
    }

    @Test
    fun `heartbeat delayed until after expiry must not revive the lease`() = runTest {
        val namespace = "expiry-review-${UUID.randomUUID()}"
        val paused = CountDownLatch(1)
        val resume = CountDownLatch(1)
        val intercept = AtomicBoolean(false)
        val client = RedisClient.create(redisUri())
        clients.add(client)
        client.addListener(object : CommandListener {
            override fun commandStarted(event: CommandStartedEvent) {
                if (event.command.type == CommandType.EVAL && intercept.compareAndSet(true, false)) {
                    paused.countDown()
                    check(resume.await(10, TimeUnit.SECONDS))
                }
            }
        })
        val store = RedisJobStore(client, namespace = namespace)
        val observer = RedisJobStore(redisUri(), namespace = namespace)
        stores.add(store)
        stores.add(observer)

        val execution = JobExecution(jobId = "expiry-review", scheduledAt = Instant.now())
        store.saveExecution(execution)
        assertTrue(store.claimExecution(execution.id, "worker", Duration.ofSeconds(2)))
        val before = observer.getExecution(execution.id)!!
        val expiresAt = before.expiresAt!!
        intercept.set(true)
        val heartbeat = async(Dispatchers.IO) {
            store.heartbeat(execution.id, "worker", Duration.ofMinutes(1))
        }
        try {
            assertTrue(paused.await(5, TimeUnit.SECONDS))
            assertTrue(Instant.now().isBefore(expiresAt), "Heartbeat must start while lease is valid")
            withContext(Dispatchers.IO) {
                Thread.sleep(Duration.between(Instant.now(), expiresAt).toMillis().coerceAtLeast(0) + 100)
            }
            assertTrue(Instant.now().isAfter(expiresAt))
            assertEquals(before, observer.getExecution(execution.id), "No reclamation or status change occurred")
        } finally {
            resume.countDown()
        }
        val renewed = heartbeat.await()
        val after = observer.getExecution(execution.id)!!
        assertFalse(renewed, "A request reaching Redis after lease expiry must be rejected")
        assertEquals(before, after)
    }

    @Test
    fun `resetExpiredExecutions recovers running executions after heartbeat stops`() = runTest {
        val store = createStore()
        val expiredRunning = JobExecution(
            jobId = "expired-running-job",
            scheduledAt = Instant.now().minusSeconds(60),
            startedAt = Instant.now().minusSeconds(30),
            expiresAt = Instant.now().minusSeconds(1),
            status = ExecutionStatus.RUNNING,
            workerId = "lost-worker",
            lockKey = "expired-running-lock"
        )
        store.saveExecution(expiredRunning)

        val recovered = store.resetExpiredExecutions(Instant.now())

        val updated = store.getExecution(expiredRunning.id)
        assertEquals(1, recovered)
        assertEquals(ExecutionStatus.PENDING, updated?.status)
        assertEquals(null, updated?.workerId)
        assertEquals(null, updated?.startedAt)
        assertEquals(null, updated?.expiresAt)
        assertFalse(store.isLockHeld("expired-running-lock"))
        assertEquals(listOf(expiredRunning.id), store.listEligibleExecutions(Instant.now()).map { it.id })
    }

    @Test
    fun `resetExpiredExecutions does not clobber a concurrent reclaim`() = runTest {
        val namespace = "reset-reclaim-race-${UUID.randomUUID()}"
        val paused = CountDownLatch(1)
        val resume = CountDownLatch(1)
        val intercept = AtomicBoolean(false)
        val client = RedisClient.create(redisUri())
        clients.add(client)
        client.addListener(object : CommandListener {
            override fun commandSucceeded(event: CommandSucceededEvent) {
                if (intercept.get() && event.command.type == CommandType.HGET && intercept.compareAndSet(true, false)) {
                    paused.countDown()
                    check(resume.await(10, TimeUnit.SECONDS))
                }
            }
        })
        val resettingStore = RedisJobStore(client, namespace = namespace)
        val reclaimingStore = RedisJobStore(redisUri(), namespace = namespace)
        stores.add(resettingStore)
        stores.add(reclaimingStore)

        val now = Instant.now()
        val expiredRunning = JobExecution(
            jobId = "reset-race-job",
            scheduledAt = now.minusSeconds(60),
            startedAt = now.minusSeconds(30),
            expiresAt = now.minusSeconds(1),
            status = ExecutionStatus.RUNNING,
            workerId = "old-worker",
            lockKey = "reset-race-lock"
        )
        reclaimingStore.saveExecution(expiredRunning)

        intercept.set(true)
        val resetDeferred = async(Dispatchers.IO) {
            resettingStore.resetExpiredExecutions(now)
        }
        try {
            assertTrue(paused.await(5, TimeUnit.SECONDS))
            assertTrue(reclaimingStore.claimExecution(expiredRunning.id, "new-worker", Duration.ofMinutes(1)))
        } finally {
            resume.countDown()
        }

        assertEquals(0, resetDeferred.await(), "Reset must not clobber an execution that was reclaimed concurrently")
        val stored = reclaimingStore.getExecution(expiredRunning.id)
        assertEquals(ExecutionStatus.CLAIMED, stored?.status)
        assertEquals("new-worker", stored?.workerId)
        assertTrue(reclaimingStore.isLockHeld("reset-race-lock"))
    }

    @Test
    fun `claim and heartbeat respect configured lease durations`() = runTest {
        val store = createStore()
        val execution = JobExecution(jobId = "configured-lease-job", scheduledAt = Instant.now())
        store.saveExecution(execution)

        assertTrue(store.claimExecution(execution.id, "worker-1", Duration.ofMillis(150)))
        val shortLease = store.getExecution(execution.id)?.expiresAt!!
        assertTrue(shortLease <= Instant.now().plusMillis(500))

        assertTrue(store.heartbeat(execution.id, "worker-1", Duration.ofSeconds(2)))
        val extendedLease = store.getExecution(execution.id)?.expiresAt!!

        assertTrue(extendedLease > shortLease.plusMillis(1_000))
    }

    @Test
    fun `supersede atomically marks active executions and cleans stale lock members`() = runTest {
        val namespace = "supersede-cleanup-${UUID.randomUUID()}"
        val store = RedisJobStore(redisUri(), namespace = namespace)
        stores.add(store)
        val lockKey = "replace-lock"
        val activeExecution = JobExecution(jobId = "replace-job", scheduledAt = Instant.now(), lockKey = lockKey)
        val excludedExecution = JobExecution(jobId = "replace-job", scheduledAt = Instant.now(), lockKey = lockKey)
        val staleExecutionId = UUID.randomUUID()
        store.saveExecution(activeExecution)
        store.saveExecution(excludedExecution)
        assertTrue(store.claimExecution(activeExecution.id, "worker-1", Duration.ofMinutes(5)))
        assertTrue(store.claimExecution(excludedExecution.id, "worker-2", Duration.ofMinutes(5)))
        addStaleLockMember(namespace, lockKey, staleExecutionId)

        val superseded = store.supersedeExecutionsByLockKey(lockKey, excludeExecutionId = excludedExecution.id)

        assertEquals(listOf(activeExecution.id), superseded)
        assertEquals(ExecutionStatus.SUPERSEDED, store.getExecution(activeExecution.id)?.status)
        assertEquals(ExecutionStatus.CLAIMED, store.getExecution(excludedExecution.id)?.status)
        assertFalse(redisLockMembers(namespace, lockKey).contains(staleExecutionId.toString()))
    }

    @Test
    fun `claims execution once under concurrent contention`() = runTest {
        val store = createStore()
        val execution = JobExecution(jobId = "contended-job", scheduledAt = Instant.now())
        store.saveExecution(execution)

        val claims = (1..50).map { worker ->
            async(Dispatchers.Default) {
                store.claimExecution(execution.id, "worker-$worker", Duration.ofMinutes(5))
            }
        }.awaitAll()

        assertEquals(1, claims.count { it })
    }

    @Test
    fun `round trips structured payloads`() = runTest {
        val store = createStore()
        val payload = mapOf(
            "string" to "value",
            "number" to 42L,
            "boolean" to true,
            "list" to listOf("a", 1L, false),
            "nested" to mapOf("key" to null)
        )
        val execution = JobExecution(
            jobId = "payload-job",
            scheduledAt = Instant.now(),
            payload = payload
        )

        store.saveExecution(execution)

        assertEquals(payload, store.getExecution(execution.id)?.payload)
    }

    @Test
    fun `fails fast for unsupported payloads`() = runTest {
        val store = createStore()
        val execution = JobExecution(
            jobId = "bad-payload-job",
            scheduledAt = Instant.now(),
            payload = mapOf(1 to "non-string-key")
        )

        try {
            store.saveExecution(execution)
        } catch (e: IllegalArgumentException) {
            assertTrue(e.message?.contains("Unsupported map key type") == true)
            return@runTest
        }
        error("Expected unsupported payload to fail")
    }

    @Test
    fun `fails fast for unsupported numeric and object payloads`() = runTest {
        val store = createStore()

        assertThrows(IllegalArgumentException::class.java) {
            runBlocking {
                store.saveExecution(JobExecution(jobId = "nan-payload", scheduledAt = Instant.now(), payload = Double.NaN))
            }
        }
        assertThrows(IllegalArgumentException::class.java) {
            runBlocking {
                store.saveExecution(JobExecution(jobId = "object-payload", scheduledAt = Instant.now(), payload = Any()))
            }
        }
        assertThrows(IllegalArgumentException::class.java) {
            runBlocking {
                store.saveExecution(JobExecution(jobId = "null-key-payload", scheduledAt = Instant.now(), payload = mapOf(null to "value")))
            }
        }
    }

    @Test
    fun `lists jobs and returns null for missing records`() = runTest {
        val store = createStore()
        val first = job("redis-list-first")
        val second = job("redis-list-second")

        store.saveJob(first)
        store.saveJob(second)

        assertEquals(setOf(first.id, second.id), store.listJobs().map { it.id }.toSet())
        assertNull(store.getJob("missing-job"))
        assertNull(store.getExecution(UUID.randomUUID()))
    }

    @Test
    fun `status updates cover terminal and non terminal redis indexes`() = runTest {
        val store = createStore()
        val running = JobExecution(jobId = "redis-running", scheduledAt = Instant.now(), lockKey = "status-lock")
        val success = JobExecution(jobId = "redis-success", scheduledAt = Instant.now(), lockKey = "status-lock")
        store.saveExecution(running)
        store.saveExecution(success)

        store.updateExecutionStatus(running.id, ExecutionStatus.RUNNING)
        store.updateExecutionStatus(success.id, ExecutionStatus.SUCCESS, "done")

        assertEquals(ExecutionStatus.RUNNING, store.getExecution(running.id)?.status)
        assertNull(store.getExecution(running.id)?.completedAt)
        assertTrue(store.isLockHeld("status-lock"))
        assertEquals(ExecutionStatus.SUCCESS, store.getExecution(success.id)?.status)
        assertEquals("done", store.getExecution(success.id)?.error)
        assertNotNull(store.getExecution(success.id)?.completedAt)
        assertFalse(store.claimExecution(success.id, "worker", Duration.ofMinutes(1)))
        assertFalse(store.claimExecution(UUID.randomUUID(), "worker", Duration.ofMinutes(1)))
        assertFalse(store.heartbeat(success.id, "worker", Duration.ofMinutes(1)))
        assertFalse(store.heartbeat(UUID.randomUUID(), "worker", Duration.ofMinutes(1)))

        // Missing execution status update branch
        store.updateExecutionStatus(UUID.randomUUID(), ExecutionStatus.RUNNING)

        // Heartbeat on claimed execution
        val claimedForHeartbeat = JobExecution(jobId = "redis-hb-claimed", scheduledAt = Instant.now())
        store.saveExecution(claimedForHeartbeat)
        assertTrue(store.claimExecution(claimedForHeartbeat.id, "hb-worker", Duration.ofMinutes(1)))
        assertTrue(store.heartbeat(claimedForHeartbeat.id, "hb-worker", Duration.ofMinutes(1)))

        // Terminal statuses (MISFIRED and DEAD_LETTERED)
        val misfired = JobExecution(jobId = "redis-misfired", scheduledAt = Instant.now())
        val deadLettered = JobExecution(jobId = "redis-dead", scheduledAt = Instant.now())
        store.saveExecution(misfired)
        store.saveExecution(deadLettered)
        store.updateExecutionStatus(misfired.id, ExecutionStatus.MISFIRED)
        store.updateExecutionStatus(deadLettered.id, ExecutionStatus.DEAD_LETTERED)
        assertEquals(ExecutionStatus.MISFIRED, store.getExecution(misfired.id)?.status)
        assertEquals(ExecutionStatus.DEAD_LETTERED, store.getExecution(deadLettered.id)?.status)
    }

    @Test
    fun `eligible reset lock exclusion and supersede cover inactive redis branches`() = runTest {
        val store = createStore()
        val now = Instant.now()
        val lockKey = "redis-edge-lock"
        val expiredClaimed = JobExecution(
            jobId = "redis-expired-claimed",
            scheduledAt = now.minusSeconds(10),
            status = ExecutionStatus.CLAIMED,
            startedAt = now.minusSeconds(5),
            expiresAt = now.minusSeconds(1),
            workerId = "old-worker",
            lockKey = lockKey
        )
        val expiredRunning = JobExecution(
            jobId = "redis-expired-running",
            scheduledAt = now.minusSeconds(10),
            status = ExecutionStatus.RUNNING,
            startedAt = now.minusSeconds(5),
            expiresAt = now.minusSeconds(1),
            workerId = "old-worker-running",
            lockKey = "expired-running-lock"
        )
        val activeClaimed = JobExecution(jobId = "redis-active-claimed", scheduledAt = now, lockKey = lockKey)
        val activeRunning = JobExecution(jobId = "redis-active-running", scheduledAt = now, lockKey = lockKey)
        val excluded = JobExecution(jobId = "redis-excluded", scheduledAt = now, lockKey = lockKey)
        val pending = JobExecution(jobId = "redis-pending", scheduledAt = now, lockKey = lockKey)
        listOf(expiredClaimed, expiredRunning, activeClaimed, activeRunning, excluded, pending).forEach { store.saveExecution(it) }

        assertTrue(store.listEligibleExecutions(now, 10).map { it.id }.contains(expiredClaimed.id))
        assertTrue(store.listEligibleExecutions(now, 10).map { it.id }.contains(expiredRunning.id))
        assertEquals(2, store.resetExpiredExecutions(now))
        assertTrue(store.claimExecution(activeClaimed.id, "worker-1", Duration.ofMinutes(5)))
        assertTrue(store.claimExecution(activeRunning.id, "worker-2", Duration.ofMinutes(5)))
        store.updateExecutionStatus(activeRunning.id, ExecutionStatus.RUNNING)
        assertTrue(store.claimExecution(excluded.id, "worker-3", Duration.ofMinutes(5)))

        assertTrue(store.isLockHeld(lockKey))
        assertTrue(store.isLockHeld(lockKey, excludeExecutionId = excluded.id))
        assertFalse(store.isLockHeld("expired-running-lock"))
        assertFalse(store.isLockHeld("missing-lock"))

        val superseded = store.supersedeExecutionsByLockKey(lockKey, excludeExecutionId = excluded.id)

        assertEquals(setOf(activeClaimed.id, activeRunning.id), superseded.toSet())
        assertEquals(ExecutionStatus.SUPERSEDED, store.getExecution(activeClaimed.id)?.status)
        assertEquals(ExecutionStatus.SUPERSEDED, store.getExecution(activeRunning.id)?.status)
        assertNotNull(store.getExecution(activeClaimed.id)?.completedAt)
        assertEquals(ExecutionStatus.CLAIMED, store.getExecution(excluded.id)?.status)
        assertEquals(ExecutionStatus.PENDING, store.getExecution(pending.id)?.status)
        assertEquals(emptyList<UUID>(), store.supersedeExecutionsByLockKey("missing-lock"))
    }

    @Test
    fun `supports rich payloads in redis store`() = runTest {
        val store = createStore()
        val payload = mapOf(
            "str" to "hello",
            "long" to 42L,
            "double" to 3.1415,
            "boolTrue" to true,
            "boolFalse" to false,
            "nullVal" to null,
            "list" to listOf("a", 100L, 2.718, true, false, null)
        )
        val execution = JobExecution(jobId = "redis-rich-payload", scheduledAt = Instant.now(), payload = payload)
        store.saveExecution(execution)

        val retrieved = store.getExecution(execution.id)
        assertEquals(payload, retrieved?.payload)
    }

    @Test
    fun `close shuts down client when config is null`() {
        val constructor = RedisJobStore::class.java.getDeclaredConstructor(
            RedisClient::class.java,
            String::class.java,
            Boolean::class.javaPrimitiveType,
            RedisJobStoreConfig::class.java
        )
        constructor.isAccessible = true
        val client = RedisClient.create(redisUri())
        val store = constructor.newInstance(client, "reflection-ns-${UUID.randomUUID()}", true, null) as RedisJobStore
        store.close()
    }

    @Test
    fun `saveExecution covers completedAt serialization and null expiresAt for claimed and running`() = runTest {
        val store = createStore()
        val now = Instant.now()
        val completed = JobExecution(jobId = "completed-job", scheduledAt = now, completedAt = now)
        val claimedNoExp = JobExecution(jobId = "claimed-no-exp", scheduledAt = now, status = ExecutionStatus.CLAIMED, expiresAt = null)
        val runningNoExp = JobExecution(jobId = "running-no-exp", scheduledAt = now, status = ExecutionStatus.RUNNING, expiresAt = null)

        store.saveExecution(completed)
        store.saveExecution(claimedNoExp)
        store.saveExecution(runningNoExp)

        assertEquals(now, store.getExecution(completed.id)?.completedAt)
        assertEquals(ExecutionStatus.CLAIMED, store.getExecution(claimedNoExp.id)?.status)
        assertEquals(ExecutionStatus.RUNNING, store.getExecution(runningNoExp.id)?.status)
    }

    @Test
    fun `corrupted redis data structure throws RedisException caught by inRedisContext`() = runTest {
        val namespace = "wrongtype-${UUID.randomUUID()}"
        val store = RedisJobStore(redisUri(), namespace = namespace)
        stores.add(store)

        io.lettuce.core.RedisClient.create(redisUri()).use { client ->
            client.connect().use { connection ->
                connection.sync().set("$namespace:jobs", "string-not-hash")
            }
        }

        assertThrows(io.lettuce.core.RedisException::class.java) {
            runBlocking {
                store.listJobs()
            }
        }
    }

    @Test
    fun `payload decoder round-trips scientific unquoted numbers via PayloadCodec`() = runBlocking {
        assertEquals("1e500", io.khrona.core.PayloadCodec.decodeFromJsonString("1e500"))
    }

    @Test
    fun `cleanupCompletedExecutions skips when cleanup lock is held and releases lock after completion`() = runBlocking {
        val namespace = "khrona:test:${UUID.randomUUID()}"
        val store = RedisJobStore(redisUri(), namespace = namespace).also { stores.add(it) }
        val oldCompletedAt = Instant.now().minusSeconds(3600)
        val exec = JobExecution(
            jobId = "cleanup-lock-job",
            scheduledAt = oldCompletedAt.minusSeconds(10),
            status = ExecutionStatus.SUCCESS,
            completedAt = oldCompletedAt
        )
        store.saveExecution(exec)

        RedisClient.create(redisUri()).use { client ->
            client.connect().use { conn ->
                val sync = conn.sync()
                sync.set("$namespace:cleanup:lock", "other-node", io.lettuce.core.SetArgs.Builder.ex(30))

                val skipped = store.cleanupCompletedExecutions(
                    before = Instant.now(),
                    statuses = setOf(ExecutionStatus.SUCCESS),
                    limit = 100
                )
                assertEquals(0, skipped)
                assertNotNull(store.getExecution(exec.id))

                sync.del("$namespace:cleanup:lock")

                val cleaned = store.cleanupCompletedExecutions(
                    before = Instant.now(),
                    statuses = setOf(ExecutionStatus.SUCCESS),
                    limit = 100
                )
                assertEquals(1, cleaned)
                assertNull(store.getExecution(exec.id))
                assertNull(sync.get("$namespace:cleanup:lock"))
            }
        }
    }

    @Test
    fun `saveExecution with PENDING does not overwrite an already CLAIMED or RUNNING execution`() = runTest {
        val namespace = "save-vs-claim-${UUID.randomUUID()}"
        val store = RedisJobStore(redisUri(), namespace = namespace).also { stores.add(it) }
        val now = Instant.now()
        val initial = JobExecution(
            id = UUID.randomUUID(),
            jobId = "startup-race-job",
            scheduledAt = now.minusSeconds(1),
            status = ExecutionStatus.PENDING
        )
        store.saveExecution(initial)
        assertTrue(store.claimExecution(initial.id, "worker-a", Duration.ofMinutes(5)))

        // Simulate a second scheduler node attempting to save the initial deterministic PENDING execution late
        store.saveExecution(initial.copy(status = ExecutionStatus.PENDING, workerId = null, expiresAt = null))

        val current = store.getExecution(initial.id)
        assertEquals(ExecutionStatus.CLAIMED, current?.status)
        assertEquals("worker-a", current?.workerId)
        assertNotNull(redisScoreOrNull(namespace, "claimed", initial.id))
        assertNull(redisScoreOrNull(namespace, "pending", initial.id))
    }

    @Test
    fun `listEligibleExecutions resetExpiredExecutions and isLockHeld self-heal orphan index entries`() = runTest {
        val namespace = "self-heal-${UUID.randomUUID()}"
        val store = RedisJobStore(redisUri(), namespace = namespace).also { stores.add(it) }
        val now = Instant.now()
        val orphanPending = UUID.randomUUID()
        val orphanClaimed = UUID.randomUUID()
        val orphanRunning = UUID.randomUUID()
        val orphanLockHolder = UUID.randomUUID()
        val staleTerminalInPending = JobExecution(
            jobId = "stale-terminal-job",
            scheduledAt = now.minusSeconds(20),
            status = ExecutionStatus.SUCCESS,
            completedAt = now.minusSeconds(5)
        )
        val realDue = JobExecution(
            jobId = "real-due-job",
            scheduledAt = now.minusSeconds(1),
            status = ExecutionStatus.PENDING
        )
        store.saveExecution(staleTerminalInPending)
        store.saveExecution(realDue)

        RedisClient.create(redisUri()).use { client ->
            client.connect().use { conn ->
                val sync = conn.sync()
                val pastScore = now.minusSeconds(10).toEpochMilli().toDouble()
                sync.zadd("$namespace:pending", pastScore, orphanPending.toString())
                sync.zadd("$namespace:pending", pastScore - 1000.0, staleTerminalInPending.id.toString())
                sync.zadd("$namespace:claimed", pastScore, orphanClaimed.toString())
                sync.zadd("$namespace:running", pastScore, orphanRunning.toString())
                sync.sadd("$namespace:locks:heal-lock", orphanLockHolder.toString())
            }
        }

        assertEquals(emptyList<JobExecution>(), store.listEligibleExecutions(now, limit = 0))
        assertEquals(emptyList<JobExecution>(), store.listEligibleExecutions(now, limit = -1))

        // Even with limit = 1, the orphan and stale terminal entry in pending must be evicted and realDue must be returned
        val eligible = store.listEligibleExecutions(now, limit = 1)
        assertEquals(listOf(realDue.id), eligible.map { it.id })
        assertNull(redisScoreOrNull(namespace, "pending", orphanPending))
        assertNull(redisScoreOrNull(namespace, "pending", staleTerminalInPending.id))

        // resetExpiredExecutions must evict orphan claimed/running entries
        assertEquals(0, store.resetExpiredExecutions(now))
        assertNull(redisScoreOrNull(namespace, "claimed", orphanClaimed))
        assertNull(redisScoreOrNull(namespace, "running", orphanRunning))

        // isLockHeld must evict orphan lock member and return false
        assertFalse(store.isLockHeld("heal-lock"))
        assertTrue(redisLockMembers(namespace, "heal-lock").isEmpty())
    }

    @Test
    fun `inRedisContext maps Redis OOM errors to KhronaRedisOomException`() = runTest {
        val namespace = "oom-test-${UUID.randomUUID()}"
        val store = RedisJobStore(redisUri(), namespace = namespace).also { stores.add(it) }
        RedisClient.create(redisUri()).use { client ->
            client.connect().use { conn ->
                val sync = conn.sync()
                try {
                    sync.configSet("maxmemory", "100")
                    sync.configSet("maxmemory-policy", "noeviction")
                    assertThrows(KhronaRedisOomException::class.java) {
                        runBlocking {
                            store.saveExecution(
                                JobExecution(
                                    jobId = "oom-job",
                                    scheduledAt = Instant.now(),
                                    payload = "x".repeat(4096)
                                )
                            )
                        }
                    }
                } finally {
                    sync.configSet("maxmemory", "0")
                }
            }
        }
    }

    @Test
    fun `clusterNamespace wraps namespace in hash tag and maps all store keys to identical cluster keyslot`() {
        val clusterNs = RedisJobStoreConfig.clusterNamespace("khrona-prod")
        assertEquals("{khrona-prod}", clusterNs)
        assertEquals("{already-tagged}", RedisJobStoreConfig.clusterNamespace("{already-tagged}"))
        assertThrows(IllegalArgumentException::class.java) {
            RedisJobStoreConfig.clusterNamespace("   ")
        }
        assertThrows(IllegalArgumentException::class.java) {
            RedisJobStoreConfig.clusterNamespace("{}bad")
        }
        assertThrows(IllegalArgumentException::class.java) {
            RedisJobStoreConfig.clusterNamespace("}bad{")
        }

        val keys = listOf(
            "$clusterNs:jobs",
            "$clusterNs:executions",
            "$clusterNs:pending",
            "$clusterNs:claimed",
            "$clusterNs:running",
            "$clusterNs:cleanup:lock",
            "$clusterNs:locks:my-lock",
            "$clusterNs:execution-locks:123",
            "$clusterNs:claim-locks:123"
        )
        val slots = keys.map { io.lettuce.core.cluster.SlotHash.getSlot(it) }.toSet()
        assertEquals(1, slots.size, "All keys in a hash-tagged namespace must map to the exact same Redis Cluster slot")
    }

    @Test
    fun `claimExecution safely rejects corrupt job definition JSON without throwing`() = runTest {
        val namespace = "corrupt-job-claim-${UUID.randomUUID()}"
        val store = RedisJobStore(redisUri(), namespace = namespace).also { stores.add(it) }
        val execution = JobExecution(
            jobId = "corrupt-job-def",
            scheduledAt = Instant.now().minusSeconds(5),
            status = ExecutionStatus.PENDING
        )
        store.saveExecution(execution)

        RedisClient.create(redisUri()).use { client ->
            client.connect().use { conn ->
                conn.sync().hset("$namespace:jobs", "corrupt-job-def", "{not-valid-json")
            }
        }

        assertFalse(store.claimExecution(execution.id, "worker-1", Duration.ofMinutes(1)))
        assertEquals(ExecutionStatus.PENDING, store.getExecution(execution.id)?.status)
    }

    @Test
    fun `checkHealth returns DOWN when Redis connection is closed`() = runTest {
        val store = RedisJobStore(redisUri(), namespace = "closed-health-${UUID.randomUUID()}")
        assertEquals(io.khrona.core.HealthStatus.UP, store.checkHealth().status)

        store.close()
        val down = store.checkHealth()
        assertEquals(io.khrona.core.HealthStatus.DOWN, down.status)
        assertNotNull(down.errorType)
    }

    @Test
    fun `concurrent DLQ replay succeeds atomically once and corrupt job JSON blocks replay`() = runBlocking {
        val namespace = "dlq-race-redis-${UUID.randomUUID()}"
        val store1 = RedisJobStore(redisUri(), namespace = namespace).also { stores.add(it) }
        val store2 = RedisJobStore(redisUri(), namespace = namespace).also { stores.add(it) }

        val jobId = "redis-replay-race"
        store1.saveJob(job(jobId))
        val dlqExec = JobExecution(
            jobId = jobId,
            scheduledAt = Instant.now().minusSeconds(10),
            status = ExecutionStatus.DEAD_LETTERED,
            error = "boom"
        )
        store1.saveExecution(dlqExec)

        val latch = CountDownLatch(1)
        val deferred1 = async(Dispatchers.IO) {
            latch.await(5, TimeUnit.SECONDS)
            store1.replayDeadLetterExecution(
                dlqExec.id,
                JobExecution(jobId = jobId, scheduledAt = Instant.now()),
                auditError = "replay-1"
            )
        }
        val deferred2 = async(Dispatchers.IO) {
            latch.await(5, TimeUnit.SECONDS)
            store2.replayDeadLetterExecution(
                dlqExec.id,
                JobExecution(jobId = jobId, scheduledAt = Instant.now()),
                auditError = "replay-2"
            )
        }
        latch.countDown()
        val results = listOf(deferred1.await(), deferred2.await())
        assertEquals(1, results.count { it })
        assertEquals(ExecutionStatus.REPLAYED, store1.getExecution(dlqExec.id)?.status)
        assertEquals(1, store1.listExecutions(io.khrona.core.JobExecutionQuery(jobId = jobId, statuses = setOf(ExecutionStatus.PENDING))).size)

        // Corrupt job JSON blocks DLQ replay safely
        val corruptJobId = "redis-corrupt-dlq"
        val corruptDlq = JobExecution(
            jobId = corruptJobId,
            scheduledAt = Instant.now().minusSeconds(5),
            status = ExecutionStatus.DEAD_LETTERED
        )
        store1.saveExecution(corruptDlq)
        RedisClient.create(redisUri()).use { client ->
            client.connect().use { conn ->
                conn.sync().hset("$namespace:jobs", corruptJobId, "{corrupt")
            }
        }
        assertFalse(
            store1.replayDeadLetterExecution(
                corruptDlq.id,
                JobExecution(jobId = corruptJobId, scheduledAt = Instant.now())
            )
        )
        assertEquals(ExecutionStatus.DEAD_LETTERED, store1.getExecution(corruptDlq.id)?.status)

        // Corrupt job JSON also fails closed when completeExecution considers follow-up scheduling
        val corruptActive = JobExecution(
            jobId = corruptJobId,
            scheduledAt = Instant.now().minusSeconds(5),
            status = ExecutionStatus.PENDING
        )
        store1.saveExecution(corruptActive)
        // Temporarily store a valid job definition to claim the execution, then corrupt it before completion
        store1.saveJob(job(corruptJobId))
        assertTrue(store1.claimExecution(corruptActive.id, "worker-corrupt", Duration.ofMinutes(1)))
        RedisClient.create(redisUri()).use { client ->
            client.connect().use { conn ->
                conn.sync().hset("$namespace:jobs", corruptJobId, "{corrupt")
            }
        }
        val suppressedNext = JobExecution(
            jobId = corruptJobId,
            scheduledAt = Instant.now().plusSeconds(60),
            status = ExecutionStatus.PENDING
        )
        assertTrue(
            store1.completeExecution(
                id = corruptActive.id,
                status = ExecutionStatus.SUCCESS,
                workerId = "worker-corrupt",
                nextExecution = suppressedNext
            )
        )
        assertEquals(ExecutionStatus.SUCCESS, store1.getExecution(corruptActive.id)?.status)
        assertNull(store1.getExecution(suppressedNext.id))
    }

    @Test
    fun `cross-node Redis tombstoning blocks claims cancels pending and preserves terminal history`() = runBlocking {
        val namespace = "tombstone-redis-${UUID.randomUUID()}"
        val adminStore = RedisJobStore(redisUri(), namespace = namespace).also { stores.add(it) }
        val workerStore = RedisJobStore(redisUri(), namespace = namespace).also { stores.add(it) }

        val jobId = "redis-retired-job"
        adminStore.saveJob(job(jobId))
        val p1 = JobExecution(jobId = jobId, scheduledAt = Instant.now().minusSeconds(10), status = ExecutionStatus.PENDING)
        val p2 = JobExecution(jobId = jobId, scheduledAt = Instant.now().minusSeconds(5), status = ExecutionStatus.PENDING)
        val dlq = JobExecution(jobId = jobId, scheduledAt = Instant.now().minusSeconds(20), status = ExecutionStatus.DEAD_LETTERED, error = "keep-err")
        listOf(p1, p2, dlq).forEach { adminStore.saveExecution(it) }

        val adminScheduler = io.khrona.core.Scheduler(
            io.khrona.core.KhronaConfig().apply {
                this.store = adminStore
                pollingInterval = Duration.ofSeconds(10)
            },
            CoroutineScope(Dispatchers.Default + kotlinx.coroutines.SupervisorJob())
        )
        try {
            val tombResult = adminScheduler.tombstoneJob(jobId, reason = "eol")
            assertTrue(tombResult.success)
            assertEquals(setOf(p1.id, p2.id), tombResult.affectedExecutionIds.toSet())

            assertEquals(ExecutionStatus.CANCELLED, workerStore.getExecution(p1.id)?.status)
            assertEquals(ExecutionStatus.CANCELLED, workerStore.getExecution(p2.id)?.status)
            assertEquals(ExecutionStatus.DEAD_LETTERED, workerStore.getExecution(dlq.id)?.status)

            val latePending = JobExecution(jobId = jobId, scheduledAt = Instant.now().minusSeconds(1), status = ExecutionStatus.PENDING)
            workerStore.saveExecution(latePending)
            assertFalse(workerStore.claimExecution(latePending.id, "worker-2", Duration.ofMinutes(1)))
            assertEquals(ExecutionStatus.PENDING, workerStore.getExecution(latePending.id)?.status)
        } finally {
            adminScheduler.stop()
        }
    }

    @Test
    fun `corrupt json in redis does not break polling or scripts`() = runTest {
        val namespace = "corrupt-json-${UUID.randomUUID()}"
        val store = RedisJobStore(redisUri(), namespace = namespace).also { stores.add(it) }
        val now = Instant.now()
        val corruptId = UUID.randomUUID()
        val badSchemaId = UUID.randomUUID()
        val validPending = JobExecution(
            jobId = "valid-job",
            scheduledAt = now.minusSeconds(1),
            status = ExecutionStatus.PENDING,
            lockKey = "shared-lock"
        )
        store.saveExecution(validPending)

        RedisClient.create(redisUri()).use { client ->
            client.connect().use { conn ->
                val sync = conn.sync()
                val score = now.minusSeconds(2).toEpochMilli().toDouble()
                // Malformed JSON that fails cjson.decode
                sync.hset("$namespace:executions", corruptId.toString(), "{not-valid-json")
                sync.zadd("$namespace:pending", score, corruptId.toString())
                sync.zadd("$namespace:claimed", score, corruptId.toString())
                sync.sadd("$namespace:locks:shared-lock", corruptId.toString())
                sync.sadd("$namespace:execution-locks:$corruptId", "$namespace:locks:shared-lock")
                // Valid JSON that fails StoredExecution decoding in Kotlin
                sync.hset("$namespace:executions", badSchemaId.toString(), """{"id":"$badSchemaId","jobId":"bad-job","status":"BOGUS","scheduledAt":"${now.minusSeconds(2)}"}""")
                sync.zadd("$namespace:pending", score, badSchemaId.toString())
            }
        }

        // listEligibleExecutions must skip corrupt records and return the valid execution
        val eligible = store.listEligibleExecutions(now, 10)
        assertEquals(listOf(validPending.id), eligible.map { it.id })

        // Other Lua scripts must not crash on the corrupt record
        assertFalse(store.claimExecution(corruptId, "worker-1", Duration.ofMinutes(1)))
        assertFalse(store.heartbeat(corruptId, "worker-1", Duration.ofMinutes(1)))
        assertFalse(store.updateExecutionStatus(corruptId, ExecutionStatus.SUCCESS, null, "worker-1"))
        assertFalse(store.isLockHeld("shared-lock"))
        assertEquals(0, store.resetExpiredExecutions(now))
        assertTrue(store.supersedeExecutionsByLockKey("shared-lock").isEmpty())
        assertTrue(store.seedInitialExecution(JobExecution(jobId = "new-seed-job", scheduledAt = now)))
        store.saveExecution(JobExecution(id = corruptId, jobId = "corrupt-overwrite", scheduledAt = now, status = ExecutionStatus.PENDING))
    }

    @Test
    fun `completeExecution fences stale worker after lease expiry`() = runTest {
        val store = createStore()
        val now = Instant.now()
        val exec = JobExecution(
            jobId = "redis-fencing-job",
            scheduledAt = now.minusSeconds(10),
            status = ExecutionStatus.RUNNING,
            workerId = "stale-worker",
            startedAt = now.minusSeconds(5),
            expiresAt = now.minusSeconds(1)
        )
        val next = JobExecution(jobId = "redis-fencing-job", scheduledAt = now.plusSeconds(60))
        store.saveExecution(exec)

        val completed = store.completeExecution(exec.id, ExecutionStatus.SUCCESS, null, "stale-worker", next)

        assertFalse(completed, "A worker whose lease has expired must not be able to commit completion")
        assertEquals(ExecutionStatus.RUNNING, store.getExecution(exec.id)?.status)
        assertNull(store.getExecution(next.id), "A fenced completion must not schedule nextExecution")
    }

    @Test
    fun `resetExpiredExecutions enforces redis server time against future client now`() = runTest {
        val store = createStore()
        val now = Instant.now()
        val live = JobExecution(jobId = "server-time-job", scheduledAt = now.minusSeconds(1))
        store.saveExecution(live)
        assertTrue(store.claimExecution(live.id, "worker-1", Duration.ofMinutes(5)))

        val resetCount = store.resetExpiredExecutions(now.plusSeconds(600))

        assertEquals(0, resetCount, "Future client clock must not reset a lease that is still live on Redis server TIME")
        assertEquals(ExecutionStatus.CLAIMED, store.getExecution(live.id)?.status)
    }

    @Test
    fun `seedInitialExecution and cancelPendingExecutions use per-job indexes without full ZRANGE scan`() = runTest {
        val namespace = "per-job-idx-${UUID.randomUUID()}"
        val store = RedisJobStore(redisUri(), namespace = namespace).also { stores.add(it) }
        val now = Instant.now()
        val seeded = JobExecution(jobId = "indexed-job", scheduledAt = now)
        assertTrue(store.seedInitialExecution(seeded))
        assertFalse(store.seedInitialExecution(JobExecution(jobId = "indexed-job", scheduledAt = now)))

        val extra = JobExecution(jobId = "indexed-job", scheduledAt = now.plusSeconds(5))
        store.saveExecution(extra)
        val cancelled = store.cancelPendingExecutions("indexed-job", "cancelled")
        assertEquals(setOf(seeded.id, extra.id), cancelled.toSet())
        assertTrue(store.seedInitialExecution(JobExecution(jobId = "indexed-job", scheduledAt = now)))

        val scripts = listOf("SEED_INITIAL_EXECUTION_SCRIPT", "CANCEL_PENDING_BY_JOB_SCRIPT")
        for (name in scripts) {
            val field = RedisJobStore::class.java.getDeclaredField(name).apply { isAccessible = true }
            val lua = field.get(null) as String
            assertFalse(lua.contains("ZRANGE"), "$name must not perform O(N) ZRANGE full-index scans")
        }
    }

    @AfterEach
    fun tearDown() {
        stores.forEach { it.close() }
        stores.clear()
        clients.forEach { it.shutdown() }
        clients.clear()
    }

    @Test
    fun `extractExecutionId handles valid missing non-string non-object and malformed json`() {
        val store = RedisJobStore(redisUri(), namespace = "extract-id-${UUID.randomUUID()}").also { stores.add(it) }
        val id = UUID.randomUUID().toString()
        assertEquals(id, store.extractExecutionId("""{"id":"$id","status":"PENDING"}"""))
        assertNull(store.extractExecutionId("""{"status":"PENDING"}"""))
        assertNull(store.extractExecutionId("""{"id":123}"""))
        assertNull(store.extractExecutionId("""["not","an","object"]"""))
        assertNull(store.extractExecutionId("{broken"))
    }

    @Test
    fun `listEligibleExecutions logs skips and cleans index for undecodable PENDING json`() = runTest {
        val namespace = "undecodable-pending-${UUID.randomUUID()}"
        val store = RedisJobStore(redisUri(), namespace = namespace).also { stores.add(it) }
        val badId = UUID.randomUUID()
        val now = Instant.now()
        RedisClient.create(redisUri()).use { client ->
            client.connect().use { conn ->
                val sync = conn.sync()
                val score = now.minusSeconds(2).toEpochMilli().toDouble()
                sync.hset(
                    "$namespace:executions",
                    badId.toString(),
                    """{"id":"$badId","jobId":"bad","status":"PENDING","scheduledAt":"not-an-instant"}"""
                )
                sync.zadd("$namespace:pending", score, badId.toString())
            }
        }

        val eligible = store.listEligibleExecutions(now, limit = 10)
        assertTrue(eligible.none { it.id == badId })
        assertNull(redisScoreOrNull(namespace, "pending", badId))
    }

    private fun redisUri(): String = "redis://${redis.host}:${redis.getMappedPort(6379)}"

    private fun job(id: String) = JobDefinition(
        id = id,
        handler = {},
        trigger = IntervalTrigger(Duration.ofMinutes(1))
    )

    private fun redisScore(namespace: String, index: String, id: UUID): Double {
        RedisClient.create(redisUri()).use { client ->
            client.connect().use { connection ->
                return connection.sync().zscore("$namespace:$index", id.toString())
            }
        }
    }

    private fun redisScoreOrNull(namespace: String, index: String, id: UUID): Double? {
        RedisClient.create(redisUri()).use { client ->
            client.connect().use { connection ->
                return connection.sync().zscore("$namespace:$index", id.toString())
            }
        }
    }

    private fun addStaleLockMember(namespace: String, lockKey: String, id: UUID) {
        RedisClient.create(redisUri()).use { client ->
            client.connect().use { connection ->
                connection.sync().sadd("$namespace:locks:$lockKey", id.toString())
                connection.sync().sadd("$namespace:execution-locks:$id", "$namespace:locks:$lockKey")
            }
        }
    }

    private fun redisLockMembers(namespace: String, lockKey: String): Set<String> {
        RedisClient.create(redisUri()).use { client ->
            client.connect().use { connection ->
                return connection.sync().smembers("$namespace:locks:$lockKey")
            }
        }
    }
}
