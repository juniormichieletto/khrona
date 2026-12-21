package io.khrona.store.jdbc

import io.khrona.core.*
import kotlinx.coroutines.*
import org.h2.jdbcx.JdbcDataSource
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant
import java.util.UUID
import javax.sql.DataSource

class JdbcUpgradeMigrationTest {
    private fun source() = JdbcDataSource().apply {
        setURL("jdbc:h2:mem:${UUID.randomUUID()};DB_CLOSE_DELAY=-1")
        user = "sa"
    }

    @Test
    fun `fresh migration records history once`() = runBlocking {
        val ds = source()
        val store = JdbcJobStore(ds)
        store.migrate()
        val before = history(ds)
        assertEquals(listOf(1), before.map { it.first })
        store.migrate()
        assertEquals(before, history(ds))
    }

    @Test
    fun `concurrent migrations record one baseline`() = runBlocking {
        val ds = source()
        coroutineScope {
            List(8) { async(Dispatchers.IO) { JdbcJobStore(ds).migrate() } }.awaitAll()
        }
        assertEquals(listOf(1), history(ds).map { it.first })
    }

    @Test
    fun `invalid history is rejected`() = runBlocking {
        val ds = source()
        val store = JdbcJobStore(ds)
        store.migrate()
        ds.connection.use { c ->
            c.createStatement().use { it.executeUpdate("UPDATE khrona_schema_history SET checksum = 'bad'") }
        }
        val error = assertThrows(IllegalStateException::class.java) { runBlocking { store.migrate() } }
        assertTrue(error.message!!.contains("checksum", ignoreCase = true))
    }

    @Test
    fun `populated legacy schema survives migration and reopen`() = runBlocking {
        val ds = source()
        createLegacySchema(ds, H2Dialect())
        verifyLegacyUpgrade(ds)
    }

    @Test
    fun `unknown history version is rejected`() = runBlocking {
        val ds = source()
        val store = JdbcJobStore(ds)
        store.migrate()
        ds.connection.use { c ->
            c.createStatement().use { it.executeUpdate("UPDATE khrona_schema_history SET version = 2") }
        }
        val error = assertThrows(IllegalStateException::class.java) { runBlocking { store.migrate() } }
        assertTrue(error.message!!.contains("unexpected version 2"))
    }
}

internal fun createLegacySchema(ds: DataSource, dialect: JdbcDialect) {
    var sql = JdbcUpgradeMigrationTest::class.java.getResource("/khrona_v0_7_schema.sql")!!.readText()
    if (dialect is OracleDialect) sql = sql.replace("TEXT", "CLOB").replace("IF NOT EXISTS ", "")
    if (dialect is MySqlDialect) {
        sql = sql.replace("CREATE INDEX IF NOT EXISTS", "CREATE INDEX")
            .replace(" TIMESTAMP", " DATETIME(6)")
            .replace("DEFAULT CURRENT_TIMESTAMP", "DEFAULT CURRENT_TIMESTAMP(6)")
    }
    ds.connection.use { c ->
        c.createStatement().use { stmt ->
            sql.split(';').map(String::trim).filter(String::isNotEmpty).forEach { stmt.execute(it) }
        }
    }
}

internal suspend fun verifyLegacyUpgrade(ds: DataSource) {
    val legacy = JdbcJobStore(ds)
    val job = JobDefinition(id = "once", handler = {}, trigger = OneTimeTrigger(Instant.EPOCH))
    legacy.saveJob(job)
    val once = JobExecution(jobId = job.id, scheduledAt = Instant.EPOCH)
    assertTrue(legacy.seedInitialExecution(once))
    legacy.updateExecutionStatus(once.id, ExecutionStatus.SUCCESS)
    val pending = JobExecution(jobId = "retry", scheduledAt = Instant.parse("2026-01-01T00:00:00Z"), attempt = 2)
    val claimed = JobExecution(jobId = "claimed", scheduledAt = pending.scheduledAt)
    legacy.saveExecution(pending)
    legacy.saveExecution(claimed)
    assertTrue(legacy.claimExecution(claimed.id, "owner", Duration.ofHours(1)))
    val before = listOf(once, pending, claimed).map { legacy.getExecution(it.id) }
    coroutineScope {
        List(4) { async(Dispatchers.IO) { JdbcJobStore(ds).migrate() } }.awaitAll()
    }
    val reopened = JdbcJobStore(ds)
    reopened.migrate()
    assertEquals(before, listOf(once, pending, claimed).map { reopened.getExecution(it.id) })
    assertEquals(1, reopened.cleanupCompletedExecutions(Instant.now().plusSeconds(60)))
    assertNull(reopened.getExecution(once.id))
    assertFalse(reopened.seedInitialExecution(once))
    assertFalse(reopened.heartbeat(claimed.id, "other", Duration.ofMinutes(1)))
    assertTrue(reopened.heartbeat(claimed.id, "owner", Duration.ofMinutes(1)))
    assertEquals(listOf(1), history(ds).map { it.first })
}

internal fun history(ds: DataSource) = ds.connection.use { c ->
    c.createStatement().use { stmt ->
        stmt.executeQuery("SELECT version, checksum, applied_at FROM khrona_schema_history ORDER BY version").use { rs ->
            buildList {
                while (rs.next()) add(Triple(rs.getInt(1), rs.getString(2), rs.getTimestamp(3)))
            }
        }
    }
}
