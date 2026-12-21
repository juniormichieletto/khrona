package io.khrona.store.jdbc

import org.slf4j.LoggerFactory
import java.security.MessageDigest
import java.sql.Connection
import java.sql.SQLException
import javax.sql.DataSource

private val migrationLogger = LoggerFactory.getLogger("io.khrona.store.jdbc.JdbcSchemaMigration")

private data class SchemaMigration(
    val version: Int,
    val description: String,
    val statements: List<String>,
    val mysqlExtras: List<String> = emptyList()
) {
    // Checksum is derived solely from the immutable versioned SQL resource so it stays
    // identical across all database engines and immune to dialect-specific conversion tweaks.
    val checksum: String = computeMigrationChecksum(statements)
}

internal fun parseMigrationStatements(rawSql: String): List<String> =
    rawSql.replace("\r\n", "\n")
        .replace('\r', '\n')
        .split(';')
        .map(String::trim)
        .filter(String::isNotEmpty)

internal fun computeMigrationChecksum(statements: List<String>): String =
    MessageDigest.getInstance("SHA-256")
        .digest(statements.joinToString(";\n").toByteArray(Charsets.UTF_8))
        .joinToString("") { "%02x".format(it) }

private val mysqlBaselineConversions = listOf(
    """
    ALTER TABLE khrona_executions
        MODIFY scheduled_at DATETIME(6) NOT NULL,
        MODIFY started_at DATETIME(6) NULL,
        MODIFY completed_at DATETIME(6) NULL,
        MODIFY claimed_at DATETIME(6) NULL,
        MODIFY expires_at DATETIME(6) NULL,
        MODIFY created_at DATETIME(6) NULL DEFAULT CURRENT_TIMESTAMP(6)
    """.trimIndent(),
    "ALTER TABLE khrona_jobs MODIFY created_at DATETIME(6) NULL DEFAULT CURRENT_TIMESTAMP(6)"
)

private val baselineValidationQueries = listOf(
    "SELECT id, definition_json, created_at FROM khrona_jobs WHERE 1 = 0",
    "SELECT id, job_id, status, scheduled_at, started_at, completed_at, claimed_at, claimed_by, expires_at, attempt, error, payload_json, lock_key, correlation_id, created_at FROM khrona_executions WHERE 1 = 0"
)

internal fun migrateJdbcSchema(dataSource: DataSource, dialect: JdbcDialect, timeout: Int) {
    val baseline = JdbcJobStore::class.java.getResource("/khrona/migrations/V1__baseline.sql")?.readText()
        ?: error("Frozen V1 baseline migration resource not found")
    val statements = parseMigrationStatements(baseline)
    val migrations = listOf(
        SchemaMigration(1, "Baseline schema", statements, mysqlBaselineConversions)
    )

    dataSource.connection.use { conn ->
        val originalAutoCommit = conn.autoCommit
        val originalIsolation = if (dialect is PostgresDialect) conn.transactionIsolation else null
        // PostgreSQL serializes DDL and history in one READ COMMITTED transaction. Other engines
        // commit DDL implicitly, so each baseline statement must be replayable.
        conn.autoCommit = dialect !is PostgresDialect
        var primaryFailure: Throwable? = null
        try {
            if (dialect is PostgresDialect) {
                if (originalIsolation != Connection.TRANSACTION_READ_COMMITTED) {
                    conn.transactionIsolation = Connection.TRANSACTION_READ_COMMITTED
                }
                conn.executeMigrationSql("SELECT pg_advisory_xact_lock(180244081, 1)", timeout)
            }
            if (dialect is MySqlDialect) {
                withMySqlMigrationLock(conn, timeout) {
                    applyMigrations(conn, dialect, timeout, migrations)
                }
            } else {
                applyMigrations(conn, dialect, timeout, migrations)
            }
            if (!conn.autoCommit) conn.commit()
        } catch (t: Throwable) {
            primaryFailure = t
            if (!conn.isClosed && !conn.autoCommit) {
                runCatching { conn.rollback() }.onFailure { t.addSuppressed(it) }
            }
            throw t
        } finally {
            if (!conn.isClosed) {
                val restoreError = runCatching {
                    conn.autoCommit = originalAutoCommit
                    if (originalIsolation != null && conn.transactionIsolation != originalIsolation) {
                        conn.transactionIsolation = originalIsolation
                    }
                }.exceptionOrNull()
                if (restoreError != null) {
                    migrationLogger.warn(
                        "Failed to restore JDBC connection state after migration; aborting physical connection",
                        restoreError
                    )
                    runCatching { conn.abort { it.run() } }.onFailure { runCatching { conn.close() } }
                    if (primaryFailure != null) {
                        primaryFailure.addSuppressed(restoreError)
                    } else {
                        throw restoreError
                    }
                }
            }
        }
    }
}

private fun withMySqlMigrationLock(conn: Connection, timeout: Int, block: () -> Unit) {
    // SHA2(..., 256) produces 64 hex chars, matching MySQL's 64-character GET_LOCK name limit.
    val lockName = "SHA2(CONCAT('khrona_schema:', COALESCE(DATABASE(), '')), 256)"
    var lockAttempted = false
    var lockAcquired = false
    var lockDefinitelyNotHeld = false
    var primaryFailure: Throwable? = null
    try {
        lockAttempted = true
        val lockResult = conn.queryMigrationString("SELECT GET_LOCK($lockName, $timeout)", timeout + 5)
        lockAcquired = lockResult == "1"
        if (!lockAcquired) {
            lockDefinitelyNotHeld = true
        }
        check(lockAcquired) { "Could not acquire Khrona schema migration lock" }
        val timeZone = conn.queryMigrationString("SELECT @@session.time_zone", timeout)
        var blockFailure: Throwable? = null
        try {
            conn.executeMigrationSql("SET SESSION time_zone = '+00:00'", timeout)
            block()
        } catch (t: Throwable) {
            blockFailure = t
            throw t
        } finally {
            if (!conn.isClosed) {
                val restoreError = runCatching {
                    conn.prepareStatement("SET SESSION time_zone = ?").use {
                        it.queryTimeout = timeout
                        it.setString(1, timeZone)
                        it.execute()
                    }
                }.exceptionOrNull()
                if (restoreError != null) {
                    migrationLogger.warn("Failed to restore MySQL session time_zone; aborting physical connection", restoreError)
                    runCatching { conn.abort { it.run() } }.onFailure { runCatching { conn.close() } }
                    if (blockFailure != null) {
                        blockFailure.addSuppressed(restoreError)
                    } else {
                        throw restoreError
                    }
                }
            }
        }
    } catch (t: Throwable) {
        primaryFailure = t
        throw t
    } finally {
        if (lockAttempted && !lockDefinitelyNotHeld && !conn.isClosed) {
            if (!lockAcquired) {
                // GET_LOCK threw an ambiguous error (e.g. read timeout); abort the physical connection
                // so a potentially acquired session-level lock cannot leak back into the pool.
                migrationLogger.warn("MySQL migration lock acquisition failed ambiguously; aborting physical connection")
                runCatching { conn.abort { it.run() } }.onFailure { runCatching { conn.close() } }
            } else {
                val released = runCatching {
                    conn.queryMigrationString("SELECT RELEASE_LOCK($lockName)", timeout)
                }.getOrNull()
                if (released != "1") {
                    migrationLogger.warn("MySQL migration lock release returned '{}'; aborting physical connection", released)
                    runCatching { conn.abort { it.run() } }.onFailure { runCatching { conn.close() } }
                    val releaseError = IllegalStateException("Failed to release Khrona MySQL schema migration lock (result=$released)")
                    if (primaryFailure != null) {
                        primaryFailure.addSuppressed(releaseError)
                    } else {
                        throw releaseError
                    }
                }
            }
        }
    }
}

private fun Connection.queryMigrationString(sql: String, timeout: Int): String? =
    createStatement().use { stmt ->
        stmt.queryTimeout = timeout
        stmt.executeQuery(sql).use { rs ->
            check(rs.next()) { "Migration query returned no result" }
            rs.getString(1)
        }
    }

private fun applyMigrations(conn: Connection, dialect: JdbcDialect, timeout: Int, migrations: List<SchemaMigration>) {
    val historySql = """
        CREATE TABLE IF NOT EXISTS khrona_schema_history (
            version INT PRIMARY KEY,
            description VARCHAR(255) NOT NULL,
            checksum VARCHAR(64) NOT NULL,
            applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL
        )
    """.trimIndent()
    conn.executeReplayableDdl(adaptSql(historySql, dialect), dialect, timeout)
    val applied = validateHistory(conn, migrations, timeout)
    for (migration in migrations.drop(applied)) {
        for (statement in migration.statements) {
            conn.executeReplayableDdl(adaptSql(statement, dialect), dialect, timeout)
        }
        if (dialect is MySqlDialect) {
            for (statement in migration.mysqlExtras) {
                conn.executeReplayableDdl(statement, dialect, timeout)
            }
        }
        if (migration.version == 1) {
            verifyBaselineSchema(conn, timeout)
        }
        try {
            conn.prepareStatement(
                "INSERT INTO khrona_schema_history (version, description, checksum) VALUES (?, ?, ?)"
            ).use { stmt ->
                stmt.queryTimeout = timeout
                stmt.setInt(1, migration.version)
                stmt.setString(2, migration.description)
                stmt.setString(3, migration.checksum)
                stmt.executeUpdate()
            }
        } catch (e: SQLException) {
            // A concurrent replay on an implicit-commit engine may have won the insert.
            if (!(e.sqlState == "23505" || (dialect is OracleDialect && e.errorCode == 1))) throw e
            check(validateHistory(conn, migrations, timeout) >= migration.version) {
                "Concurrent Khrona schema migration history is missing version ${migration.version}"
            }
        }
    }
}

private fun verifyBaselineSchema(conn: Connection, timeout: Int) {
    for (query in baselineValidationQueries) {
        try {
            conn.createStatement().use { stmt ->
                stmt.queryTimeout = timeout
                stmt.executeQuery(query).use { /* metadata validation only */ }
            }
        } catch (e: SQLException) {
            throw IllegalStateException(
                "Incompatible existing Khrona schema failed baseline validation ($query): ${e.message}",
                e
            )
        }
    }
}

private fun validateHistory(conn: Connection, migrations: List<SchemaMigration>, timeout: Int): Int =
    conn.createStatement().use { stmt ->
        stmt.queryTimeout = timeout
        stmt.executeQuery("SELECT version, description, checksum FROM khrona_schema_history ORDER BY version").use { rs ->
            var count = 0
            var highestSeen = 0
            while (rs.next()) {
                val version = rs.getInt("version")
                val expected = migrations.getOrNull(count)
                if (expected == null) {
                    // All known migrations (1..migrations.size) matched contiguously.
                    // Tolerate contiguous newer backward-compatible schema versions for rolling upgrades/rollbacks.
                    check(version == highestSeen + 1) {
                        "Invalid Khrona schema history: unexpected version $version"
                    }
                    highestSeen = version
                    continue
                }
                check(expected.version == version) {
                    "Invalid Khrona schema history: unexpected version $version"
                }
                check(expected.checksum == rs.getString("checksum")) {
                    "Khrona schema migration checksum mismatch for version $version"
                }
                check(expected.description == rs.getString("description")) {
                    "Invalid Khrona schema migration description for version $version"
                }
                highestSeen = version
                count++
            }
            if (highestSeen > migrations.size) {
                migrationLogger.warn(
                    "Database schema version {} is newer than this binary's latest known migration {}; skipping migrations",
                    highestSeen,
                    migrations.size
                )
            }
            count
        }
    }

private fun adaptSql(sql: String, dialect: JdbcDialect): String = when (dialect) {
    is OracleDialect -> sql.replace("TEXT", "CLOB").replace("IF NOT EXISTS ", "")
    is MySqlDialect -> sql.replace("CREATE INDEX IF NOT EXISTS", "CREATE INDEX")
        .replace(" TIMESTAMP", " DATETIME(6)")
        .replace("DEFAULT CURRENT_TIMESTAMP", "DEFAULT CURRENT_TIMESTAMP(6)")
    else -> sql
}

private fun Connection.executeMigrationSql(sql: String, timeout: Int) {
    createStatement().use { stmt ->
        stmt.queryTimeout = timeout
        stmt.execute(sql)
    }
}

private fun Connection.executeReplayableDdl(sql: String, dialect: JdbcDialect, timeout: Int) {
    try {
        executeMigrationSql(sql, timeout)
    } catch (e: SQLException) {
        val create = sql.startsWith("CREATE TABLE") || sql.startsWith("CREATE INDEX")
        val duplicateOracleObject = dialect is OracleDialect && create && e.errorCode == 955
        val duplicateMySqlIndex = dialect is MySqlDialect && sql.startsWith("CREATE INDEX") && e.errorCode == 1061
        // H2 can race inside CREATE INDEX IF NOT EXISTS and expose an internal
        // duplicate-object error. Re-execute the idempotent SQL after the winner.
        val duplicateH2Object = dialect is H2Dialect && create && e.errorCode == 50000 &&
            e.message.orEmpty().contains("object already exists:", ignoreCase = true)
        if (duplicateH2Object) {
            executeMigrationSql(sql, timeout)
        } else if (!duplicateOracleObject && !duplicateMySqlIndex) {
            throw e
        }
    }
}
