package io.khrona.compatibility

import io.khrona.core.CompositeKhronaObserver
import io.khrona.core.ErrorDiagnosticFormatter
import io.khrona.core.ExecutionContext
import io.khrona.core.ExecutionOutcome
import io.khrona.core.ExecutionStatus
import io.khrona.core.HealthStatus
import io.khrona.core.JobExecution
import io.khrona.core.Khrona
import io.khrona.core.KhronaObserver
import io.khrona.core.PayloadCodec
import io.khrona.core.ReconciliationAction
import io.khrona.core.ScheduleReason
import io.khrona.core.Scheduler
import io.khrona.core.observedBy
import io.khrona.ktor.Khrona as KtorKhrona
import io.khrona.observability.MicrometerKhronaObserver
import io.khrona.observability.OpenTelemetryKhronaObserver
import io.khrona.store.jdbc.H2Dialect
import io.khrona.store.jdbc.JdbcJobStore
import io.khrona.store.memory.MemoryJobStore
import io.khrona.store.redis.RedisJobStoreConfig
import io.ktor.server.application.install
import io.ktor.server.application.plugin
import io.ktor.server.testing.testApplication
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import io.opentelemetry.api.OpenTelemetry
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.Serializable
import org.h2.jdbcx.JdbcDataSource
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant
import java.time.ZoneId
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes

/**
 * Finalized 1.0 public API & SPI external-consumer verification suite.
 *
 * Exercises the complete supported public surface across `khrona-core`, `khrona-ktor`,
 * `khrona-observability`, `khrona-store-memory`, `khrona-store-jdbc`, and `khrona-store-redis`
 * without internal friend visibility.
 */
class PublicApiSurfaceCompatibilityTest {

    @Serializable
    data class OrderSyncPayloadV1(
        val orderId: String,
        val totalCents: Long
    )

    @Serializable
    data class OrderSyncPayloadV2(
        val orderId: String,
        val totalCents: Long,
        val region: String = "GLOBAL"
    )

    @Test
    fun `finalized 1_0 handler ExecutionContext PayloadCodec observability and operator APIs work end-to-end across stores`() {
        val dataSource = JdbcDataSource().apply {
            setURL("jdbc:h2:mem:compat_api1_${UUID.randomUUID()};DB_CLOSE_DELAY=-1")
            user = "sa"
            password = ""
        }
        val baseJdbcStore = JdbcJobStore(dataSource, H2Dialect())
        runBlocking { baseJdbcStore.migrate() }

        val meterRegistry = SimpleMeterRegistry()
        val micrometer = MicrometerKhronaObserver(meterRegistry)
        val otel = OpenTelemetryKhronaObserver(OpenTelemetry.noop())
        val outcomes = CopyOnWriteArrayList<ExecutionOutcome>()
        val customObserver = object : KhronaObserver {
            override fun onExecutionCompleted(
                context: ExecutionContext,
                outcome: ExecutionOutcome,
                duration: Duration,
                errorType: String?
            ) {
                outcomes.add(outcome)
            }
        }
        val composite = CompositeKhronaObserver(listOf(micrometer, otel, customObserver))
        val observedStore = baseJdbcStore.observedBy(composite)

        val observedContext = CompletableDeferred<Triple<UUID, Int, OrderSyncPayloadV2>>()
        var capturedScheduler: Scheduler? = null

        testApplication {
            application {
                install(KtorKhrona) {
                    store = observedStore
                    pollingInterval(25.milliseconds)
                    addObserver(composite)
                    errorFormatter = ErrorDiagnosticFormatter.bounded(256)

                    job("typed-order-sync") {
                        cron("0 0 * * *", ZoneId.of("UTC"))
                        paused = false
                        execute {
                            checkpoint()
                            // Written with V1 schema, decoded cleanly as V2 schema
                            val decoded = decodePayload<OrderSyncPayloadV2>()
                            observedContext.complete(Triple(executionId, attempt, decoded))
                        }
                    }
                }
                capturedScheduler = plugin(KtorKhrona).scheduler
            }

            startApplication()

            runBlocking {
                val scheduler: Scheduler = capturedScheduler!!
                withTimeout(5_000) {
                    while (scheduler.health().status != HealthStatus.UP) {
                        delay(15)
                    }
                }
                assertTrue(scheduler.health().isReady)

                val v1Payload = PayloadCodec.toPayload(OrderSyncPayloadV1(orderId = "ord-900", totalCents = 12_500))
                val started = scheduler.startJob("typed-order-sync", payload = v1Payload)
                assertTrue(started.success)
                val expectedId = started.affectedExecutionIds.single()

                val (seenId, seenAttempt, decodedV2) = withTimeout(5_000) { observedContext.await() }
                assertEquals(expectedId, seenId)
                assertEquals(0, seenAttempt)
                assertEquals("ord-900", decodedV2.orderId)
                assertEquals(12_500L, decodedV2.totalCents)
                assertEquals("GLOBAL", decodedV2.region)

                withTimeout(5_000) {
                    while (outcomes.isEmpty()) delay(15)
                }
                assertTrue(ExecutionOutcome.SUCCESS in outcomes)

                // Operator controls & reconciliation APIs remain accessible on Scheduler
                assertNotNull(scheduler.getJobOverview("typed-order-sync"))
                assertTrue(scheduler.listJobHistory("typed-order-sync", limit = 10).any { it.id == expectedId })
                assertEquals(0L, scheduler.countDeadLetters("typed-order-sync"))
                assertEquals(
                    0,
                    scheduler.reconcileUnregisteredJobs(ReconciliationAction.REPORT_ONLY).matchedCount
                )
            }
        }

        otel.close()

        // Redis public configuration helpers remain stable
        val clusterNs = RedisJobStoreConfig.clusterNamespace("orders")
        assertEquals("{orders}", clusterNs)
        val redisCfg = RedisJobStoreConfig(redisUri = "redis://localhost:6379", namespace = clusterNs)
        assertEquals("{orders}", redisCfg.namespace)
    }

    @Test
    fun `MemoryJobStore and JdbcJobStore produce identical normalized runtime payload types`() = runBlocking {
        val memStore = MemoryJobStore()
        val ds = JdbcDataSource().apply {
            setURL("jdbc:h2:mem:compat_parity_${UUID.randomUUID()};DB_CLOSE_DELAY=-1")
            user = "sa"
            password = ""
        }
        val jdbcStore = JdbcJobStore(ds)
        jdbcStore.migrate()

        val rawPayload = mapOf(
            "attemptLimit" to 3,
            "weight" to 1.25,
            "active" to true,
            "flags" to linkedSetOf("fast", "durable")
        )
        val execId = UUID.randomUUID()
        val execution = JobExecution(
            id = execId,
            jobId = "parity-job",
            scheduledAt = Instant.parse("2030-01-01T00:00:00Z"),
            status = ExecutionStatus.PENDING,
            payload = rawPayload
        )
        memStore.saveExecution(execution)
        jdbcStore.saveExecution(execution)

        val memLoaded = memStore.getExecution(execId)!!.payload
        val jdbcLoaded = jdbcStore.getExecution(execId)!!.payload
        assertEquals(jdbcLoaded, memLoaded)

        @Suppress("UNCHECKED_CAST")
        val memMap = memLoaded as Map<String, Any?>
        assertEquals(3L, memMap["attemptLimit"])
        assertEquals(1.25, memMap["weight"])
        assertEquals(listOf("fast", "durable"), memMap["flags"])

        val standalone = Khrona {
            store = memStore
            job("parity-job") {
                every(5.minutes)
                execute { }
            }
        }
        assertTrue(ScheduleReason.entries.contains(ScheduleReason.INITIAL_SEED))
        assertNotNull(standalone)
    }
}
