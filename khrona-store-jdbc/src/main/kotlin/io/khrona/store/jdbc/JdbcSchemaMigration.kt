package io.khrona.store.jdbc

import java.security.MessageDigest
import java.sql.Connection
import java.sql.SQLException
import javax.sql.DataSource

private data class SchemaMigration(val version: Int, val description: String, val statements: List<String>) {
    val checksum: String = MessageDigest.getInstance("SHA-256")
        .digest(statements.joinToString(";\n").toByteArray(Charsets.UTF_8))
        .joinToString("") { "%02x".format(it) }
}

private val mysqlBaselineConversions = listOf(
    "ALTER TABLE khrona_executions MODIFY scheduled_at DATETIME(6) NOT NULL",
    "ALTER TABLE khrona_executions MODIFY started_at DATETIME(6) NULL",
    "ALTER TABLE khrona_executions MODIFY completed_at DATETIME(6) NULL",
    "ALTER TABLE khrona_executions MODIFY claimed_at DATETIME(6) NULL",
    "ALTER TABLE khrona_executions MODIFY expires_at DATETIME(6) NULL",
    "ALTER TABLE khrona_executions MODIFY created_at DATETIME(6) NULL DEFAULT CURRENT_TIMESTAMP(6)",
    "ALTER TABLE khrona_jobs MODIFY created_at DATETIME(6) NULL DEFAULT CURRENT_TIMESTAMP(6)"
)

internal fun migrateJdbcSchema(dataSource: DataSource, dialect: JdbcDialect, timeout: Int) {
    val baseline = JdbcJobStore::class.java.getResource("/khrona_schema.sql")?.readText()
        ?: error("Schema file not found")
    val statements = baseline.split(';').map(String::trim).filter(String::isNotEmpty)
    val migrations = listOf(
        SchemaMigration(1, "Baseline schema", statements + mysqlBaselineConversions)
    )

    dataSource.connection.use { conn ->
        val originalAutoCommit = conn.autoCommit
        // PostgreSQL serializes DDL and history in one transaction. Other engines
        // commit DDL implicitly, so each baseline statement must be replayable.
        conn.autoCommit = dialect !is PostgresDialect
        try {
            if (dialect is PostgresDialect) {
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
        } catch (e: Exception) {
            if (!conn.isClosed && !conn.autoCommit) conn.rollback()
            throw e
        } finally {
            if (!conn.isClosed) conn.autoCommit = originalAutoCommit
        }
    }
}

private fun withMySqlMigrationLock(conn: Connection, timeout: Int, block: () -> Unit) {
    val lockName = "SHA2(CONCAT('khrona_schema:', DATABASE()), 256)"
    check(conn.queryMigrationString("SELECT GET_LOCK($lockName, $timeout)", timeout) == "1") {
        "Could not acquire Khrona schema migration lock"
    }
    try {
        val timeZone = conn.queryMigrationString("SELECT @@session.time_zone", timeout)
        try {
            conn.executeMigrationSql("SET SESSION time_zone = '+00:00'", timeout)
            block()
        } finally {
            conn.prepareStatement("SET SESSION time_zone = ?").use {
                it.queryTimeout = timeout
                it.setString(1, timeZone)
                it.execute()
            }
        }
    } finally {
        conn.queryMigrationString("SELECT RELEASE_LOCK($lockName)", timeout)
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
            if (statement in mysqlBaselineConversions && dialect !is MySqlDialect) continue
            conn.executeReplayableDdl(
                if (statement in mysqlBaselineConversions) statement else adaptSql(statement, dialect),
                dialect, timeout
            )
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

private fun validateHistory(conn: Connection, migrations: List<SchemaMigration>, timeout: Int): Int =
    conn.createStatement().use { stmt ->
        stmt.queryTimeout = timeout
        stmt.executeQuery("SELECT version, description, checksum FROM khrona_schema_history ORDER BY version").use { rs ->
            var count = 0
            while (rs.next()) {
                val version = rs.getInt("version")
                val expected = migrations.getOrNull(count)
                check(expected != null && expected.version == version) {
                    "Invalid Khrona schema history: unexpected version $version"
                }
                check(expected.checksum == rs.getString("checksum")) {
                    "Khrona schema migration checksum mismatch for version $version"
                }
                check(expected.description == rs.getString("description")) {
                    "Invalid Khrona schema migration description for version $version"
                }
                count++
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
