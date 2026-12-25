package io.khrona.store.jdbc

import io.khrona.core.*
import kotlinx.coroutines.*
import org.h2.jdbcx.JdbcDataSource
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.sql.Statement
import java.time.Duration
import java.time.Instant
import java.util.UUID
import javax.sql.DataSource

class JdbcUpgradeMigrationTest {
    private val expectedV1Checksum = "a88b876543aefe0cb007de00a16ca135c52e574775d219ce9f9fca96d67a66a0"

    private fun source() = JdbcDataSource().apply {
        setURL("jdbc:h2:mem:${UUID.randomUUID()};DB_CLOSE_DELAY=-1")
        user = "sa"
    }

    @Test
    fun `fresh migration records immutable V1 checksum once`() = runBlocking {
        val ds = source()
        val store = JdbcJobStore(ds)
        store.migrate()
        val before = history(ds)
        assertEquals(listOf(1), before.map { it.first })
        assertEquals(expectedV1Checksum, before.single().second)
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
    fun `invalid history checksum is rejected`() = runBlocking {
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
    fun `history gap without baseline version is rejected`() = runBlocking {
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
    fun `newer backward-compatible schema version is tolerated after valid baseline`() = runBlocking {
        val ds = source()
        val store = JdbcJobStore(ds)
        store.migrate()
        ds.connection.use { c ->
            c.createStatement().use {
                it.executeUpdate(
                    "INSERT INTO khrona_schema_history (version, description, checksum) VALUES (2, 'Future v2', 'abc123')"
                )
            }
        }
        // Should log warning and succeed without modifying history
        store.migrate()
        assertEquals(listOf(1, 2), history(ds).map { it.first })
    }

    @Test
    fun `newer schema version with gap after baseline is rejected`() = runBlocking {
        val ds = source()
        val store = JdbcJobStore(ds)
        store.migrate()
        ds.connection.use { c ->
            c.createStatement().use {
                it.executeUpdate(
                    "INSERT INTO khrona_schema_history (version, description, checksum) VALUES (3, 'Future v3', 'abc123')"
                )
            }
        }
        val error = assertThrows(IllegalStateException::class.java) { runBlocking { store.migrate() } }
        assertTrue(error.message!!.contains("unexpected version 3"))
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
    fun `incompatible pre-existing schema missing correlation_id fails fast without stamping V1`() = runBlocking {
        val ds = source()
        ds.connection.use { c ->
            c.createStatement().use { stmt ->
                stmt.execute("CREATE TABLE khrona_jobs (id VARCHAR(255) PRIMARY KEY, definition_json TEXT, created_at TIMESTAMP)")
                stmt.execute(
                    """
                    CREATE TABLE khrona_executions (
                        id VARCHAR(36) PRIMARY KEY,
                        job_id VARCHAR(255) NOT NULL,
                        status VARCHAR(50) NOT NULL,
                        scheduled_at TIMESTAMP NOT NULL,
                        started_at TIMESTAMP,
                        completed_at TIMESTAMP,
                        claimed_at TIMESTAMP,
                        claimed_by VARCHAR(255),
                        expires_at TIMESTAMP,
                        attempt INT DEFAULT 0,
                        error TEXT,
                        payload_json TEXT,
                        lock_key VARCHAR(255),
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    )
                    """.trimIndent()
                )
            }
        }
        val store = JdbcJobStore(ds)
        val error = assertThrows(IllegalStateException::class.java) { runBlocking { store.migrate() } }
        assertTrue(error.message!!.contains("Incompatible existing Khrona schema"))
        assertTrue(history(ds).isEmpty())
    }

    @Test
    fun `migrate handles dialect duplicate-object errors, isolation restoration, and lock errors via public API`() {
        fun mockDataSource(
            initialIsolation: Int = Connection.TRANSACTION_READ_COMMITTED,
            onExecute: (sql: String, attempt: Int) -> Unit = { _, _ -> },
            onQuery: (sql: String) -> Pair<Boolean, String?> = { false to null },
            onIsolationChanged: (Int) -> Unit = {},
            onClosed: () -> Unit = {},
            onAborted: () -> Unit = {}
        ): DataSource {
            val attemptsBySql = mutableMapOf<String, Int>()
            var currentIsolation = initialIsolation
            var autoCommit = true
            var closed = false

            val conn = Proxy.newProxyInstance(
                Connection::class.java.classLoader,
                arrayOf(Connection::class.java)
            ) { _, m, args ->
                when (m.name) {
                    "getAutoCommit" -> autoCommit
                    "setAutoCommit" -> { autoCommit = args[0] as Boolean; null }
                    "getTransactionIsolation" -> currentIsolation
                    "setTransactionIsolation" -> {
                        currentIsolation = args[0] as Int
                        onIsolationChanged(currentIsolation)
                        null
                    }
                    "isClosed" -> closed
                    "commit", "rollback" -> null
                    "abort" -> { closed = true; onAborted(); onClosed(); null }
                    "close" -> { closed = true; onClosed(); null }
                    "createStatement" -> Proxy.newProxyInstance(
                        Statement::class.java.classLoader,
                        arrayOf(Statement::class.java)
                    ) { _, sm, sargs ->
                        when (sm.name) {
                            "execute" -> {
                                val sql = sargs[0] as String
                                val attempt = (attemptsBySql[sql] ?: 0) + 1
                                attemptsBySql[sql] = attempt
                                onExecute(sql, attempt)
                                true
                            }
                            "executeQuery" -> {
                                val sql = sargs[0] as String
                                val (hasRow, value) = onQuery(sql)
                                var consumed = false
                                Proxy.newProxyInstance(
                                    ResultSet::class.java.classLoader,
                                    arrayOf(ResultSet::class.java)
                                ) { _, rm, _ ->
                                    when (rm.name) {
                                        "next" -> if (hasRow && !consumed) { consumed = true; true } else false
                                        "getString" -> value
                                        "close" -> null
                                        else -> null
                                    }
                                }
                            }
                            "setQueryTimeout", "close" -> null
                            else -> null
                        }
                    }
                    "prepareStatement" -> Proxy.newProxyInstance(
                        PreparedStatement::class.java.classLoader,
                        arrayOf(PreparedStatement::class.java)
                    ) { _, pm, _ ->
                        when (pm.name) {
                            "executeUpdate" -> 1
                            "execute" -> true
                            "setQueryTimeout", "setInt", "setString", "close" -> null
                            else -> null
                        }
                    }
                    else -> null
                }
            } as Connection

            return Proxy.newProxyInstance(
                DataSource::class.java.classLoader,
                arrayOf(DataSource::class.java)
            ) { _, m, _ ->
                if (m.name == "getConnection") conn else null
            } as DataSource
        }

        // 1. PostgreSQL switches SERIALIZABLE -> READ_COMMITTED during migration and restores afterward
        val observedIsolations = mutableListOf<Int>()
        runBlocking {
            JdbcJobStore(
                mockDataSource(
                    initialIsolation = Connection.TRANSACTION_SERIALIZABLE,
                    onIsolationChanged = { observedIsolations.add(it) }
                ),
                PostgresDialect()
            ).migrate()
        }
        assertEquals(listOf(Connection.TRANSACTION_READ_COMMITTED, Connection.TRANSACTION_SERIALIZABLE), observedIsolations)

        // 2. Oracle 955 ignored on CREATE TABLE and CREATE INDEX; non-955 rethrows
        runBlocking {
            JdbcJobStore(
                mockDataSource(onExecute = { sql, _ ->
                    if (sql.startsWith("CREATE TABLE") || sql.startsWith("CREATE INDEX")) {
                        throw SQLException("ORA-00955", "42000", 955)
                    }
                }),
                OracleDialect()
            ).migrate()
        }
        assertThrows(SQLException::class.java) {
            runBlocking {
                JdbcJobStore(
                    mockDataSource(onExecute = { sql, _ ->
                        if (sql.startsWith("CREATE TABLE")) throw SQLException("ORA-00942", "42000", 942)
                    }),
                    OracleDialect()
                ).migrate()
            }
        }

        // 3. MySQL 1061 ignored on CREATE INDEX; non-1061 or CREATE TABLE rethrows; empty lock query fails; failed release aborts conn & throws
        var abortedOnReleaseFailure = false
        val releaseEx = assertThrows(IllegalStateException::class.java) {
            runBlocking {
                JdbcJobStore(
                    mockDataSource(
                        onExecute = { sql, _ ->
                            if (sql.startsWith("CREATE INDEX")) throw SQLException("dup idx", "42000", 1061)
                        },
                        onQuery = { sql ->
                            when {
                                sql.contains("GET_LOCK") -> true to "1"
                                sql.contains("@@session.time_zone") -> true to "+00:00"
                                sql.contains("RELEASE_LOCK") -> true to "0"
                                else -> false to null
                            }
                        },
                        onClosed = { abortedOnReleaseFailure = true }
                    ),
                    MySqlDialect()
                ).migrate()
            }
        }
        assertTrue(abortedOnReleaseFailure)
        assertTrue(releaseEx.message!!.contains("release"))

        assertThrows(SQLException::class.java) {
            runBlocking {
                JdbcJobStore(
                    mockDataSource(
                        onExecute = { sql, _ ->
                            if (sql.startsWith("CREATE TABLE")) throw SQLException("dup tbl", "42000", 1061)
                        },
                        onQuery = { sql ->
                            when {
                                sql.contains("GET_LOCK") -> true to "1"
                                sql.contains("@@session.time_zone") -> true to "+00:00"
                                sql.contains("RELEASE_LOCK") -> true to "1"
                                else -> false to null
                            }
                        }
                    ),
                    MySqlDialect()
                ).migrate()
            }
        }
        assertThrows(IllegalStateException::class.java) {
            runBlocking {
                JdbcJobStore(
                    mockDataSource(onQuery = { false to null }),
                    MySqlDialect()
                ).migrate()
            }
        }
        assertThrows(IllegalStateException::class.java) {
            runBlocking {
                JdbcJobStore(
                    mockDataSource(onQuery = { sql ->
                        if (sql.contains("GET_LOCK")) true to "0" else false to null
                    }),
                    MySqlDialect()
                ).migrate()
            }
        }

        // 3b. Ambiguous MySQL GET_LOCK failure aborts physical connection so lock cannot leak to pool
        var abortedOnAmbiguousLock = false
        assertThrows(SQLException::class.java) {
            runBlocking {
                JdbcJobStore(
                    mockDataSource(
                        onQuery = { sql ->
                            if (sql.contains("GET_LOCK")) throw SQLException("Read timed out", "08S01")
                            false to null
                        },
                        onAborted = { abortedOnAmbiguousLock = true }
                    ),
                    MySqlDialect()
                ).migrate()
            }
        }
        assertTrue(abortedOnAmbiguousLock, "Ambiguous GET_LOCK failure must abort physical connection")

        // 3c. MySQL timezone restore failure preserves primary migration exception and aborts connection
        var abortedOnTzRestoreAfterFailure = false
        val primaryMigrationEx = assertThrows(SQLException::class.java) {
            runBlocking {
                val baseDs = mockDataSource(
                    onExecute = { sql, _ ->
                        if (sql.startsWith("CREATE TABLE")) throw SQLException("primary DDL failure", "42000", 1234)
                    },
                    onQuery = { sql ->
                        when {
                            sql.contains("GET_LOCK") -> true to "1"
                            sql.contains("@@session.time_zone") -> true to "-03:00"
                            sql.contains("RELEASE_LOCK") -> true to "1"
                            else -> false to null
                        }
                    },
                    onAborted = { abortedOnTzRestoreAfterFailure = true }
                )
                val baseConn = baseDs.connection
                val failingTzConn = Proxy.newProxyInstance(
                    Connection::class.java.classLoader,
                    arrayOf(Connection::class.java)
                ) { _, m, args ->
                    if (m.name == "prepareStatement" && (args[0] as String).contains("SET SESSION time_zone")) {
                        Proxy.newProxyInstance(
                            PreparedStatement::class.java.classLoader,
                            arrayOf(PreparedStatement::class.java)
                        ) { _, pm, _ ->
                            if (pm.name == "execute") throw SQLException("tz restore failed", "08S01")
                            null
                        }
                    } else {
                        m.invoke(baseConn, *(args ?: emptyArray()))
                    }
                } as Connection
                val failingTzDs = Proxy.newProxyInstance(
                    DataSource::class.java.classLoader,
                    arrayOf(DataSource::class.java)
                ) { _, m, _ ->
                    if (m.name == "getConnection") failingTzConn else null
                } as DataSource
                JdbcJobStore(failingTzDs, MySqlDialect()).migrate()
            }
        }
        assertTrue(primaryMigrationEx.message!!.contains("primary DDL failure"))
        assertTrue(primaryMigrationEx.suppressed.any { it.message?.contains("tz restore failed") == true })
        assertTrue(abortedOnTzRestoreAfterFailure)

        // 3d. MySQL timezone restore failure after successful migration aborts connection and throws
        var abortedOnTzRestoreAfterSuccess = false
        val tzRestoreEx = assertThrows(SQLException::class.java) {
            runBlocking {
                val baseDs = mockDataSource(
                    onQuery = { sql ->
                        when {
                            sql.contains("GET_LOCK") -> true to "1"
                            sql.contains("@@session.time_zone") -> true to "-03:00"
                            sql.contains("RELEASE_LOCK") -> true to "1"
                            else -> false to null
                        }
                    },
                    onAborted = { abortedOnTzRestoreAfterSuccess = true }
                )
                val baseConn = baseDs.connection
                val failingTzConn = Proxy.newProxyInstance(
                    Connection::class.java.classLoader,
                    arrayOf(Connection::class.java)
                ) { _, m, args ->
                    if (m.name == "prepareStatement" && (args[0] as String).contains("SET SESSION time_zone")) {
                        Proxy.newProxyInstance(
                            PreparedStatement::class.java.classLoader,
                            arrayOf(PreparedStatement::class.java)
                        ) { _, pm, _ ->
                            if (pm.name == "execute") throw SQLException("tz restore after success failed", "08S01")
                            null
                        }
                    } else {
                        m.invoke(baseConn, *(args ?: emptyArray()))
                    }
                } as Connection
                val failingTzDs = Proxy.newProxyInstance(
                    DataSource::class.java.classLoader,
                    arrayOf(DataSource::class.java)
                ) { _, m, _ ->
                    if (m.name == "getConnection") failingTzConn else null
                } as DataSource
                JdbcJobStore(failingTzDs, MySqlDialect()).migrate()
            }
        }
        assertTrue(tzRestoreEx.message!!.contains("tz restore after success failed"))
        assertTrue(abortedOnTzRestoreAfterSuccess)

        // 4. H2 50000 "object already exists:" retries once; other errors/messages rethrow
        var h2Retries = 0
        runBlocking {
            JdbcJobStore(
                mockDataSource(onExecute = { sql, attempt ->
                    if (sql.startsWith("CREATE INDEX") && attempt == 1) {
                        h2Retries++
                        throw SQLException("Object already exists: idx", "HY000", 50000)
                    }
                }),
                H2Dialect()
            ).migrate()
        }
        assertTrue(h2Retries > 0)

        assertThrows(SQLException::class.java) {
            runBlocking {
                JdbcJobStore(
                    mockDataSource(onExecute = { sql, _ ->
                        if (sql.startsWith("CREATE INDEX")) throw SQLException("Other H2 error", "HY000", 50000)
                    }),
                    H2Dialect()
                ).migrate()
            }
        }
        assertThrows(SQLException::class.java) {
            runBlocking {
                JdbcJobStore(
                    mockDataSource(onExecute = { sql, _ ->
                        if (sql.startsWith("CREATE INDEX")) throw SQLException("Object already exists: idx", "HY000", 42000)
                    }),
                    H2Dialect()
                ).migrate()
            }
        }
    }

    @Test
    fun `migrate preserves primary exception on rollback or connection restore failure and coalesces MySQL database name`() {
        fun failureMockDataSource(
            initialIsolation: Int = Connection.TRANSACTION_SERIALIZABLE,
            failOnMigration: Boolean = false,
            failOnRollback: Boolean = false,
            failOnRestoreAutoCommit: Boolean = false,
            failOnRestoreIsolation: Boolean = false,
            onQuery: (sql: String) -> Pair<Boolean, String?> = { false to null },
            onAborted: () -> Unit = {}
        ): DataSource {
            var currentIsolation = initialIsolation
            var autoCommit = true
            var closed = false

            val conn = Proxy.newProxyInstance(
                Connection::class.java.classLoader,
                arrayOf(Connection::class.java)
            ) { _, m, args ->
                when (m.name) {
                    "getAutoCommit" -> autoCommit
                    "setAutoCommit" -> {
                        val next = args[0] as Boolean
                        if (failOnRestoreAutoCommit && next) throw SQLException("restore autoCommit failed")
                        autoCommit = next
                        null
                    }
                    "getTransactionIsolation" -> currentIsolation
                    "setTransactionIsolation" -> {
                        val next = args[0] as Int
                        if (failOnRestoreIsolation && next == initialIsolation) throw SQLException("restore isolation failed")
                        currentIsolation = next
                        null
                    }
                    "isClosed" -> closed
                    "commit" -> null
                    "rollback" -> {
                        if (failOnRollback) throw SQLException("rollback failed")
                        null
                    }
                    "abort" -> { closed = true; onAborted(); null }
                    "close" -> { closed = true; null }
                    "createStatement" -> Proxy.newProxyInstance(
                        Statement::class.java.classLoader,
                        arrayOf(Statement::class.java)
                    ) { _, sm, sargs ->
                        when (sm.name) {
                            "execute" -> {
                                val sql = sargs[0] as String
                                if (failOnMigration && sql.startsWith("CREATE TABLE")) {
                                    throw SQLException("primary migration failure")
                                }
                                true
                            }
                            "executeQuery" -> {
                                val (hasRow, value) = onQuery(sargs[0] as String)
                                var consumed = false
                                Proxy.newProxyInstance(
                                    ResultSet::class.java.classLoader,
                                    arrayOf(ResultSet::class.java)
                                ) { _, rm, _ ->
                                    when (rm.name) {
                                        "next" -> if (hasRow && !consumed) { consumed = true; true } else false
                                        "getString" -> value
                                        "close" -> null
                                        else -> null
                                    }
                                }
                            }
                            "setQueryTimeout", "close" -> null
                            else -> null
                        }
                    }
                    "prepareStatement" -> Proxy.newProxyInstance(
                        PreparedStatement::class.java.classLoader,
                        arrayOf(PreparedStatement::class.java)
                    ) { _, pm, _ ->
                        when (pm.name) {
                            "executeUpdate" -> 1
                            "execute" -> true
                            "setQueryTimeout", "setInt", "setString", "close" -> null
                            else -> null
                        }
                    }
                    else -> null
                }
            } as Connection

            return Proxy.newProxyInstance(
                DataSource::class.java.classLoader,
                arrayOf(DataSource::class.java)
            ) { _, m, _ ->
                if (m.name == "getConnection") conn else null
            } as DataSource
        }

        // 1. Primary migration error is preserved when both rollback and autoCommit restore fail; connection is aborted
        var abortedOnPrimaryFailure = false
        val primaryEx = assertThrows(SQLException::class.java) {
            runBlocking {
                JdbcJobStore(
                    failureMockDataSource(
                        failOnMigration = true,
                        failOnRollback = true,
                        failOnRestoreAutoCommit = true,
                        onAborted = { abortedOnPrimaryFailure = true }
                    ),
                    PostgresDialect()
                ).migrate()
            }
        }
        assertEquals("primary migration failure", primaryEx.message)
        assertTrue(primaryEx.suppressed.any { it.message == "rollback failed" })
        assertTrue(primaryEx.suppressed.any { it.message == "restore autoCommit failed" })
        assertTrue(abortedOnPrimaryFailure)

        // 2. Restore failure after successful migration aborts connection and throws restore error
        var abortedOnRestoreFailure = false
        val restoreEx = assertThrows(SQLException::class.java) {
            runBlocking {
                JdbcJobStore(
                    failureMockDataSource(
                        failOnRestoreIsolation = true,
                        onAborted = { abortedOnRestoreFailure = true }
                    ),
                    PostgresDialect()
                ).migrate()
            }
        }
        assertEquals("restore isolation failed", restoreEx.message)
        assertTrue(abortedOnRestoreFailure)

        // 3. MySQL lock name uses COALESCE(DATABASE(), '') so NULL database never produces a NULL lock key
        val lockQueries = mutableListOf<String>()
        runBlocking {
            JdbcJobStore(
                failureMockDataSource(
                    onQuery = { sql ->
                        if (sql.contains("GET_LOCK") || sql.contains("RELEASE_LOCK")) {
                            lockQueries.add(sql)
                        }
                        when {
                            sql.contains("GET_LOCK") -> true to "1"
                            sql.contains("@@session.time_zone") -> true to "+00:00"
                            sql.contains("RELEASE_LOCK") -> true to "1"
                            else -> false to null
                        }
                    }
                ),
                MySqlDialect()
            ).migrate()
        }
        assertEquals(2, lockQueries.size)
        assertTrue(lockQueries.all { it.contains("COALESCE(DATABASE(), '')") })
    }

    @Test
    fun `concurrent duplicate history insert succeeds only when winner recorded version`() {
        val ds = source()
        val realStore = JdbcJobStore(ds)
        runBlocking { realStore.migrate() }
        assertEquals(1, history(ds).size)

        fun wrappingConn(historyRowsAfterConflict: Int): Connection {
            val real = ds.connection
            var firstSelect = true
            return Proxy.newProxyInstance(
                Connection::class.java.classLoader,
                arrayOf(Connection::class.java)
            ) { _, m, args ->
                when (m.name) {
                    "prepareStatement" -> {
                        val sql = args[0] as String
                        if (sql.contains("INSERT INTO khrona_schema_history")) {
                            Proxy.newProxyInstance(
                                PreparedStatement::class.java.classLoader,
                                arrayOf(PreparedStatement::class.java)
                            ) { _, pm, _ ->
                                when (pm.name) {
                                    "executeUpdate" -> throw SQLException("dup", "23505", 0)
                                    "setQueryTimeout", "setInt", "setString", "close" -> null
                                    else -> null
                                }
                            }
                        } else {
                            m.invoke(real, *(args ?: emptyArray()))
                        }
                    }
                    "createStatement" -> {
                        val realStmt = m.invoke(real, *(args ?: emptyArray())) as Statement
                        Proxy.newProxyInstance(
                            Statement::class.java.classLoader,
                            arrayOf(Statement::class.java)
                        ) { _, sm, sargs ->
                            if (sm.name == "executeQuery" && (sargs[0] as String).contains("khrona_schema_history")) {
                                val returnEmpty = firstSelect || historyRowsAfterConflict == 0
                                firstSelect = false
                                if (returnEmpty) {
                                    Proxy.newProxyInstance(
                                        ResultSet::class.java.classLoader,
                                        arrayOf(ResultSet::class.java)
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
            } as Connection
        }

        fun mockDs(factory: () -> Connection): DataSource =
            Proxy.newProxyInstance(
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

    @Test
    fun `mysql migration batches khrona_executions alter and buffers GET_LOCK query timeout`() = runBlocking {
        val executedSql = mutableListOf<String>()
        var getLockQueryTimeout: Int? = null
        var getLockSql: String? = null
        var currentQueryTimeout = 0
        var autoCommit = true
        var closed = false

        val conn = Proxy.newProxyInstance(
            Connection::class.java.classLoader,
            arrayOf(Connection::class.java)
        ) { _, m, args ->
            when (m.name) {
                "getAutoCommit" -> autoCommit
                "setAutoCommit" -> { autoCommit = args[0] as Boolean; null }
                "isClosed" -> closed
                "close" -> { closed = true; null }
                "createStatement" -> Proxy.newProxyInstance(
                    Statement::class.java.classLoader,
                    arrayOf(Statement::class.java)
                ) { _, sm, sargs ->
                    when (sm.name) {
                        "setQueryTimeout" -> { currentQueryTimeout = sargs[0] as Int; null }
                        "execute" -> {
                            executedSql.add(sargs[0] as String)
                            true
                        }
                        "executeQuery" -> {
                            val sql = sargs[0] as String
                            val result: Pair<Boolean, String?> = when {
                                sql.contains("GET_LOCK") -> {
                                    getLockSql = sql
                                    getLockQueryTimeout = currentQueryTimeout
                                    true to "1"
                                }
                                sql.contains("@@session.time_zone") -> true to "+00:00"
                                sql.contains("RELEASE_LOCK") -> true to "1"
                                else -> false to null
                            }
                            var next = result.first
                            Proxy.newProxyInstance(
                                ResultSet::class.java.classLoader,
                                arrayOf(ResultSet::class.java)
                            ) { _, rm, _ ->
                                when (rm.name) {
                                    "next" -> { val current = next; next = false; current }
                                    "getString" -> result.second
                                    "close" -> null
                                    else -> null
                                }
                            }
                        }
                        "close" -> null
                        else -> null
                    }
                }
                "prepareStatement" -> Proxy.newProxyInstance(
                    PreparedStatement::class.java.classLoader,
                    arrayOf(PreparedStatement::class.java)
                ) { _, pm, _ ->
                    when (pm.name) {
                        "execute" -> true
                        "executeUpdate" -> 1
                        "setQueryTimeout", "setInt", "setString", "close" -> null
                        else -> null
                    }
                }
                else -> null
            }
        } as Connection

        val ds = Proxy.newProxyInstance(
            DataSource::class.java.classLoader,
            arrayOf(DataSource::class.java)
        ) { _, m, _ ->
            if (m.name == "getConnection") conn else null
        } as DataSource

        JdbcJobStore(ds, MySqlDialect(), queryTimeoutSeconds = 30).migrate()

        val executionAlters = executedSql.filter { it.startsWith("ALTER TABLE khrona_executions") }
        val jobAlters = executedSql.filter { it.startsWith("ALTER TABLE khrona_jobs") }
        assertEquals(1, executionAlters.size, "Expected a single batched ALTER TABLE for khrona_executions")
        assertEquals(1, jobAlters.size, "Expected a single ALTER TABLE for khrona_jobs")
        assertTrue(executionAlters.single().contains("MODIFY scheduled_at DATETIME(6) NOT NULL"))
        assertTrue(executionAlters.single().contains("MODIFY created_at DATETIME(6) NULL DEFAULT CURRENT_TIMESTAMP(6)"))
        assertTrue(getLockSql!!.contains(", 30)"))
        assertEquals(35, getLockQueryTimeout, "GET_LOCK statement queryTimeout should buffer lock wait duration")
    }

    @Test
    fun `migration checksum is invariant across LF, CRLF, and CR line endings`() {
        val raw = JdbcJobStore::class.java.getResource("/khrona/migrations/V1__baseline.sql")!!.readText()
        val lf = raw.replace("\r\n", "\n").replace('\r', '\n')
        val crlf = lf.replace("\n", "\r\n")
        val cr = lf.replace("\n", "\r")

        val lfStatements = parseMigrationStatements(lf)
        val crlfStatements = parseMigrationStatements(crlf)
        val crStatements = parseMigrationStatements(cr)

        assertEquals(lfStatements, crlfStatements)
        assertEquals(lfStatements, crStatements)
        assertEquals(expectedV1Checksum, computeMigrationChecksum(lfStatements))
        assertEquals(expectedV1Checksum, computeMigrationChecksum(crlfStatements))
        assertEquals(expectedV1Checksum, computeMigrationChecksum(crStatements))
    }

    @Test
    fun `rolling upgrade coexistence preserves jobs, leases, and one-time markers alongside newer schema history`() = runBlocking {
        val ds = source()
        // Step 1: legacy v0.7 database without khrona_schema_history
        createLegacySchema(ds, H2Dialect())
        val legacyWriter = JdbcJobStore(ds)
        val onceJob = JobDefinition(id = "rolling-once", handler = {}, trigger = OneTimeTrigger(Instant.EPOCH))
        legacyWriter.saveJob(onceJob)
        val onceExec = JobExecution(jobId = onceJob.id, scheduledAt = Instant.EPOCH)
        assertTrue(legacyWriter.seedInitialExecution(onceExec))
        assertTrue(legacyWriter.updateExecutionStatus(onceExec.id, ExecutionStatus.SUCCESS))

        val recurringExec = JobExecution(
            jobId = "rolling-recurring",
            scheduledAt = Instant.parse("2026-06-01T12:00:00Z"),
            correlationId = "rolling-corr-1"
        )
        legacyWriter.saveExecution(recurringExec)
        assertTrue(legacyWriter.claimExecution(recurringExec.id, "v07-node:c1", Duration.ofMinutes(5)))

        // Step 2: candidate node migrates to V1 while v0.7 node still owns the active claim
        val candidateNode = JdbcJobStore(ds)
        candidateNode.migrate()
        assertFalse(candidateNode.heartbeat(recurringExec.id, "candidate-node:c2", Duration.ofMinutes(5)))
        assertTrue(legacyWriter.heartbeat(recurringExec.id, "v07-node:c1", Duration.ofMinutes(5)))

        // Step 3: simulate a future backward-compatible schema version (v2) already applied during rollback
        ds.connection.use { c ->
            c.createStatement().use {
                it.executeUpdate(
                    "INSERT INTO khrona_schema_history (version, description, checksum) VALUES (2, 'Future additive column', 'future-sha')"
                )
            }
        }
        candidateNode.migrate()
        assertEquals(listOf(1, 2), history(ds).map { it.first })

        // Both v0.7 node and candidate node continue operating safely on the same execution rows
        assertFalse(candidateNode.seedInitialExecution(onceExec))
        assertTrue(
            legacyWriter.completeExecution(
                id = recurringExec.id,
                status = ExecutionStatus.SUCCESS,
                workerId = "v07-node:c1"
            )
        )
        assertEquals(ExecutionStatus.SUCCESS, candidateNode.getExecution(recurringExec.id)?.status)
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
