package io.khrona.store.jdbc

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import io.khrona.core.ExecutionStatus
import io.khrona.core.HealthStatus
import io.khrona.core.JobDefinition
import io.khrona.core.JobExecution
import io.khrona.core.OneTimeTrigger
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import java.time.Duration
import java.time.Instant

@Testcontainers
class MultiNodeFailoverTest {

    companion object {
        @Container
        val postgres = PostgreSQLContainer("postgres:16-alpine").apply {
            withDatabaseName("khrona_failover")
            withUsername("test")
            withPassword("test")
        }
    }

    @Test
    fun `store outage degrades health and peer reclaims expired execution after recovery while rejecting stale owner`() = runBlocking {
        val ds = HikariDataSource(
            HikariConfig().apply {
                val sep = if (postgres.jdbcUrl.contains("?")) "&" else "?"
                jdbcUrl = "${postgres.jdbcUrl}${sep}connectTimeout=2&socketTimeout=2&cancelSignalTimeout=2"
                username = postgres.username
                password = postgres.password
                driverClassName = postgres.driverClassName
                maximumPoolSize = 4
                connectionTimeout = 2000
                validationTimeout = 1000
            }
        )
        try {
            val nodeA = JdbcJobStore(ds, queryTimeoutSeconds = 2)
            val nodeB = JdbcJobStore(ds, queryTimeoutSeconds = 2)
            nodeA.migrate()

            val job = JobDefinition(id = "failover-job", handler = {}, trigger = OneTimeTrigger(Instant.EPOCH))
            nodeA.saveJob(job)
            val execution = JobExecution(jobId = job.id, scheduledAt = Instant.now().minusSeconds(10))
            nodeA.saveExecution(execution)

            assertEquals(HealthStatus.UP, nodeA.checkHealth().status)
            assertTrue(nodeA.claimExecution(execution.id, "node-a:c1", Duration.ofMillis(100)))
            assertTrue(nodeA.updateExecutionStatus(execution.id, ExecutionStatus.RUNNING, workerId = "node-a:c1"))

            // Simulate transient store outage / network partition using Docker pause/unpause
            val docker = postgres.dockerClient
            var paused = false
            try {
                docker.pauseContainerCmd(postgres.containerId).exec()
                paused = true
                assertEquals(HealthStatus.DOWN, nodeA.checkHealth().status, "Health check must report DOWN while store is paused")
            } finally {
                if (paused) {
                    docker.unpauseContainerCmd(postgres.containerId).exec()
                }
            }

            val deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos()
            var recoveredHealth = nodeB.checkHealth()
            while (recoveredHealth.status != HealthStatus.UP && System.nanoTime() < deadline) {
                kotlinx.coroutines.delay(100)
                recoveredHealth = nodeB.checkHealth()
            }
            assertEquals(HealthStatus.UP, recoveredHealth.status, "Health check must recover to UP after store unpauses")

            // Advance recovery check past node-a's short lease expiry without relying on arbitrary sleeps
            val recoveryNow = Instant.now().plusSeconds(10)
            assertEquals(1, nodeB.resetExpiredExecutions(recoveryNow))
            assertTrue(nodeB.claimExecution(execution.id, "node-b:c2", Duration.ofSeconds(30)))

            // Stale node-a must be fenced out on both heartbeat and completion
            assertFalse(nodeA.heartbeat(execution.id, "node-a:c1", Duration.ofSeconds(30)))
            assertFalse(
                nodeA.completeExecution(
                    id = execution.id,
                    status = ExecutionStatus.FAILED,
                    error = "stale node-a",
                    workerId = "node-a:c1"
                )
            )

            // Current owner node-b completes cleanly
            assertTrue(
                nodeB.completeExecution(
                    id = execution.id,
                    status = ExecutionStatus.SUCCESS,
                    workerId = "node-b:c2"
                )
            )
            assertEquals(ExecutionStatus.SUCCESS, nodeB.getExecution(execution.id)?.status)
        } finally {
            ds.close()
        }
    }
}
