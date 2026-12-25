package io.khrona.store.jdbc

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import io.khrona.core.ExecutionStatus
import io.khrona.core.JobExecution
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.testcontainers.containers.MySQLContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import java.time.Instant

@Testcontainers
class MySqlJobStoreTest : AbstractJdbcJobStoreTest() {

    companion object {
        @Container
        val mysql = MySQLContainer("mysql:8.0").apply {
            withDatabaseName("khrona")
            withUsername("test")
            withPassword("test")
        }
    }

    override fun createDataSource(): HikariDataSource {
        val config = HikariConfig().apply {
            jdbcUrl = mysql.jdbcUrl
            username = mysql.username
            password = mysql.password
            driverClassName = mysql.driverClassName
        }
        return HikariDataSource(config)
    }

    @Test
    fun `cleanupCompletedExecutions skips locked rows on MySQL`() = runBlocking {
        val oldTime = Instant.now().minusSeconds(3600)
        val exec1 = JobExecution(
            jobId = "mysql-skip-locked-1",
            scheduledAt = oldTime.minusSeconds(10),
            status = ExecutionStatus.SUCCESS,
            completedAt = oldTime
        )
        val exec2 = JobExecution(
            jobId = "mysql-skip-locked-2",
            scheduledAt = oldTime.minusSeconds(5),
            status = ExecutionStatus.SUCCESS,
            completedAt = oldTime
        )
        store.saveExecution(exec1)
        store.saveExecution(exec2)
        store.updateExecutionStatus(exec1.id, ExecutionStatus.SUCCESS)
        store.updateExecutionStatus(exec2.id, ExecutionStatus.SUCCESS)

        dataSource.connection.use { lockConn ->
            lockConn.autoCommit = false
            lockConn.prepareStatement("SELECT id FROM khrona_executions WHERE id = ? FOR UPDATE").use { stmt ->
                stmt.setString(1, exec1.id.toString())
                stmt.executeQuery().use { it.next() }
            }

            val cleaned = store.cleanupCompletedExecutions(
                before = Instant.now().plusSeconds(60),
                statuses = setOf(ExecutionStatus.SUCCESS),
                limit = 1
            )
            assertEquals(1, cleaned)
            lockConn.rollback()
        }

        assertNotNull(store.getExecution(exec1.id))
        assertNull(store.getExecution(exec2.id))
    }

    @Test
    fun `migrate must upgrade legacy MySQL timestamp columns from non-UTC session and restore timezone`() = runBlocking {
        dataSource.connection.use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute("DROP TABLE IF EXISTS khrona_schema_history")
                stmt.execute("DROP TABLE IF EXISTS khrona_executions")
                stmt.execute("DROP TABLE IF EXISTS khrona_jobs")
                val oldSchema = JdbcUpgradeMigrationTest::class.java.getResource("/khrona_v0_7_schema.sql")!!.readText()
                    .replace("CREATE INDEX IF NOT EXISTS", "CREATE INDEX")
                oldSchema.split(';')
                    .map { it.trim() }
                    .filter { it.isNotEmpty() }
                    .forEach { stmt.execute(it) }
            }
        }
        val store = JdbcJobStore(dataSource)
        val historical = JobExecution(jobId = "historical", scheduledAt = Instant.parse("2025-01-02T03:04:05Z"))
        store.saveExecution(historical)
        val before = store.getExecution(historical.id)

        // Exercise migration on a connection whose session timezone is explicitly non-UTC
        val singleConnDs = object : javax.sql.DataSource by dataSource {
            private val pinned = dataSource.connection
            override fun getConnection(): java.sql.Connection {
                return java.lang.reflect.Proxy.newProxyInstance(
                    java.sql.Connection::class.java.classLoader,
                    arrayOf(java.sql.Connection::class.java)
                ) { _, m, args ->
                    if (m.name == "close") null else m.invoke(pinned, *(args ?: emptyArray()))
                } as java.sql.Connection
            }
            fun closePinned() = pinned.close()
        }
        try {
            singleConnDs.connection.createStatement().use { it.execute("SET SESSION time_zone = '-03:00'") }
            JdbcJobStore(singleConnDs, MySqlDialect()).migrate()
            val restoredTz = singleConnDs.connection.createStatement().use { stmt ->
                stmt.executeQuery("SELECT @@session.time_zone").use { rs ->
                    rs.next()
                    rs.getString(1)
                }
            }
            assertEquals("-03:00", restoredTz)
        } finally {
            singleConnDs.closePinned()
        }

        assertEquals(before, store.getExecution(historical.id))
        val exec = JobExecution(jobId = "once-upgrade", scheduledAt = Instant.EPOCH)
        store.saveExecution(exec)
        assertEquals(Instant.EPOCH, store.getExecution(exec.id)?.scheduledAt)
    }
}
