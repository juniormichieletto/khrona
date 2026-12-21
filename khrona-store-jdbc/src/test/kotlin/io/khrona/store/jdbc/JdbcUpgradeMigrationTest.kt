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

    @Test
    fun `invalid history description is rejected`() = runBlocking {
        val ds = source()
        val store = JdbcJobStore(ds)
        store.migrate()
        ds.connection.use { c ->
            c.createStatement().use { it.executeUpdate("UPDATE khrona_schema_history SET description = 'other'") }
        }
        val error = assertThrows(IllegalStateException::class.java) { runBlocking { store.migrate() } }
        assertTrue(error.message!!.contains("description", ignoreCase = true))
    }

    @Test
    fun `replayable DDL tolerates only expected duplicate-object errors per dialect`() {
        val method = Class.forName("io.khrona.store.jdbc.JdbcSchemaMigrationKt").getDeclaredMethod(
            "executeReplayableDdl",
            java.sql.Connection::class.java,
            String::class.java,
            JdbcDialect::class.java,
            Int::class.javaPrimitiveType
        ).apply { isAccessible = true }

        fun invoke(conn: java.sql.Connection, sql: String, dialect: JdbcDialect) {
            try {
                method.invoke(null, conn, sql, dialect, 5)
            } catch (e: java.lang.reflect.InvocationTargetException) {
                throw e.cause!!
            }
        }

        fun failingConn(ex: java.sql.SQLException, succeedOnAttempt: Int = Int.MAX_VALUE): Pair<java.sql.Connection, IntArray> {
            val attempts = intArrayOf(0)
            val stmt = java.lang.reflect.Proxy.newProxyInstance(
                java.sql.Statement::class.java.classLoader,
                arrayOf(java.sql.Statement::class.java)
            ) { _, m, _ ->
                when (m.name) {
                    "execute" -> {
                        attempts[0]++
                        if (attempts[0] < succeedOnAttempt) throw ex
                        true
                    }
                    "setQueryTimeout", "close" -> null
                    else -> null
                }
            } as java.sql.Statement
            val conn = java.lang.reflect.Proxy.newProxyInstance(
                java.sql.Connection::class.java.classLoader,
                arrayOf(java.sql.Connection::class.java)
            ) { _, m, _ ->
                if (m.name == "createStatement") stmt else null
            } as java.sql.Connection
            return conn to attempts
        }

        // Oracle 955 ignored for CREATE TABLE and CREATE INDEX, rethrown for other errors or statements
        invoke(failingConn(java.sql.SQLException("dup", "42000", 955)).first, "CREATE TABLE t (id INT)", OracleDialect())
        invoke(failingConn(java.sql.SQLException("dup", "42000", 955)).first, "CREATE INDEX i ON t (id)", OracleDialect())
        assertThrows(java.sql.SQLException::class.java) {
            invoke(failingConn(java.sql.SQLException("other", "42000", 942)).first, "CREATE TABLE t (id INT)", OracleDialect())
        }
        assertThrows(java.sql.SQLException::class.java) {
            invoke(failingConn(java.sql.SQLException("dup", "42000", 955)).first, "ALTER TABLE t ADD c INT", OracleDialect())
        }
        assertThrows(java.sql.SQLException::class.java) {
            invoke(failingConn(java.sql.SQLException("dup", "42000", 955)).first, "CREATE TABLE t (id INT)", PostgresDialect())
        }

        // MySQL 1061 ignored only for CREATE INDEX
        invoke(failingConn(java.sql.SQLException("dup idx", "42000", 1061)).first, "CREATE INDEX i ON t (id)", MySqlDialect())
        assertThrows(java.sql.SQLException::class.java) {
            invoke(failingConn(java.sql.SQLException("dup tbl", "42000", 1061)).first, "CREATE TABLE t (id INT)", MySqlDialect())
        }
        assertThrows(java.sql.SQLException::class.java) {
            invoke(failingConn(java.sql.SQLException("other", "42000", 1064)).first, "CREATE INDEX i ON t (id)", MySqlDialect())
        }
        assertThrows(java.sql.SQLException::class.java) {
            invoke(failingConn(java.sql.SQLException("dup idx", "42000", 1061)).first, "CREATE INDEX i ON t (id)", PostgresDialect())
        }

        // H2 50000 "object already exists:" retries once; other errors/messages/statements rethrow
        val (h2Conn, h2Attempts) = failingConn(
            java.sql.SQLException("Object already exists: idx", "HY000", 50000),
            succeedOnAttempt = 2
        )
        invoke(h2Conn, "CREATE INDEX i ON t (id)", H2Dialect())
        assertEquals(2, h2Attempts[0])

        val (h2TableConn, h2TableAttempts) = failingConn(
            java.sql.SQLException("Object already exists: tbl", "HY000", 50000),
            succeedOnAttempt = 2
        )
        invoke(h2TableConn, "CREATE TABLE t (id INT)", H2Dialect())
        assertEquals(2, h2TableAttempts[0])

        assertThrows(java.sql.SQLException::class.java) {
            invoke(failingConn(java.sql.SQLException("Other error", "HY000", 50000)).first, "CREATE INDEX i ON t (id)", H2Dialect())
        }
        assertThrows(java.sql.SQLException::class.java) {
            invoke(failingConn(java.sql.SQLException("Object already exists: idx", "HY000", 42000)).first, "CREATE INDEX i ON t (id)", H2Dialect())
        }
        assertThrows(java.sql.SQLException::class.java) {
            invoke(failingConn(java.sql.SQLException("Object already exists: idx", "HY000", 50000)).first, "CREATE INDEX i ON t (id)", PostgresDialect())
        }
        assertThrows(java.sql.SQLException::class.java) {
            invoke(failingConn(java.sql.SQLException("Object already exists: idx", "HY000", 50000)).first, "ALTER TABLE t ADD c INT", H2Dialect())
        }
    }

    @Test
    fun `queryMigrationString returns first column and rejects empty result sets`() {
        val method = Class.forName("io.khrona.store.jdbc.JdbcSchemaMigrationKt").getDeclaredMethod(
            "queryMigrationString",
            java.sql.Connection::class.java,
            String::class.java,
            Int::class.javaPrimitiveType
        ).apply { isAccessible = true }

        fun mockConn(hasRow: Boolean, value: String?): java.sql.Connection {
            val rs = java.lang.reflect.Proxy.newProxyInstance(
                java.sql.ResultSet::class.java.classLoader,
                arrayOf(java.sql.ResultSet::class.java)
            ) { _, m, _ ->
                when (m.name) {
                    "next" -> hasRow
                    "getString" -> value
                    "close" -> null
                    else -> null
                }
            } as java.sql.ResultSet
            val stmt = java.lang.reflect.Proxy.newProxyInstance(
                java.sql.Statement::class.java.classLoader,
                arrayOf(java.sql.Statement::class.java)
            ) { _, m, _ ->
                when (m.name) {
                    "executeQuery" -> rs
                    "setQueryTimeout", "close" -> null
                    else -> null
                }
            } as java.sql.Statement
            return java.lang.reflect.Proxy.newProxyInstance(
                java.sql.Connection::class.java.classLoader,
                arrayOf(java.sql.Connection::class.java)
            ) { _, m, _ ->
                if (m.name == "createStatement") stmt else null
            } as java.sql.Connection
        }

        assertEquals("1", method.invoke(null, mockConn(true, "1"), "SELECT 1", 5))
        val ex = assertThrows(java.lang.reflect.InvocationTargetException::class.java) {
            method.invoke(null, mockConn(false, null), "SELECT 1", 5)
        }
        assertTrue(ex.cause is IllegalStateException)
    }

    @Test
    fun `concurrent duplicate history insert succeeds only when winner recorded version`() {
        val ds = source()
        val realStore = JdbcJobStore(ds)
        runBlocking { realStore.migrate() }
        val expectedHistory = history(ds)
        assertEquals(1, expectedHistory.size)

        fun wrappingConn(historyRowsAfterConflict: Int): java.sql.Connection {
            val real = ds.connection
            var firstSelect = true
            return java.lang.reflect.Proxy.newProxyInstance(
                java.sql.Connection::class.java.classLoader,
                arrayOf(java.sql.Connection::class.java)
            ) { _, m, args ->
                when (m.name) {
                    "prepareStatement" -> {
                        val sql = args[0] as String
                        if (sql.contains("INSERT INTO khrona_schema_history")) {
                            java.lang.reflect.Proxy.newProxyInstance(
                                java.sql.PreparedStatement::class.java.classLoader,
                                arrayOf(java.sql.PreparedStatement::class.java)
                            ) { _, pm, _ ->
                                when (pm.name) {
                                    "executeUpdate" -> throw java.sql.SQLException("dup", "23505", 0)
                                    "setQueryTimeout", "setInt", "setString", "close" -> null
                                    else -> null
                                }
                            }
                        } else {
                            m.invoke(real, *(args ?: emptyArray()))
                        }
                    }
                    "createStatement" -> {
                        val realStmt = m.invoke(real, *(args ?: emptyArray())) as java.sql.Statement
                        java.lang.reflect.Proxy.newProxyInstance(
                            java.sql.Statement::class.java.classLoader,
                            arrayOf(java.sql.Statement::class.java)
                        ) { _, sm, sargs ->
                            if (sm.name == "executeQuery" && (sargs[0] as String).contains("khrona_schema_history")) {
                                val returnEmpty = firstSelect || historyRowsAfterConflict == 0
                                firstSelect = false
                                if (returnEmpty) {
                                    java.lang.reflect.Proxy.newProxyInstance(
                                        java.sql.ResultSet::class.java.classLoader,
                                        arrayOf(java.sql.ResultSet::class.java)
                                    ) { _, rm, _ ->
                                        when (rm.name) {
                                            "next" -> false
                                            "close" -> null
                                            else -> null
                                        }
                                    }
                                } else {
                                    sm.invoke(realStmt, *(sargs ?: emptyArray()))
                                }
                            } else {
                                sm.invoke(realStmt, *(sargs ?: emptyArray()))
                            }
                        }
                    }
                    else -> m.invoke(real, *(args ?: emptyArray()))
                }
            } as java.sql.Connection
        }

        fun mockDs(factory: () -> java.sql.Connection): DataSource =
            java.lang.reflect.Proxy.newProxyInstance(
                DataSource::class.java.classLoader,
                arrayOf(DataSource::class.java)
            ) { _, m, _ ->
                if (m.name == "getConnection") factory() else null
            } as DataSource

        // Winner already recorded version 1 -> succeeds
        runBlocking { JdbcJobStore(mockDs { wrappingConn(historyRowsAfterConflict = 1) }, H2Dialect()).migrate() }

        // Winner did NOT record version 1 -> fails fast
        val ex = assertThrows(IllegalStateException::class.java) {
            runBlocking { JdbcJobStore(mockDs { wrappingConn(historyRowsAfterConflict = 0) }, H2Dialect()).migrate() }
        }
        assertTrue(ex.message!!.contains("missing version 1"))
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
