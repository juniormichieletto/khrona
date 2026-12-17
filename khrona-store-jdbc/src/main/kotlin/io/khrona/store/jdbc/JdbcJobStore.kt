package io.khrona.store.jdbc

import io.khrona.core.*
import kotlinx.serialization.json.Json
import kotlinx.serialization.encodeToString
import kotlinx.serialization.decodeFromString
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.modules.SerializersModule
import kotlinx.serialization.modules.polymorphic
import kotlinx.serialization.modules.subclass
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.slf4j.LoggerFactory
import java.sql.ResultSet
import java.sql.Timestamp
import java.time.Duration
import java.time.Instant
import java.util.*
import javax.sql.DataSource

class JdbcJobStore(
    private val dataSource: DataSource,
    dialect: JdbcDialect? = null,
    private val queryTimeoutSeconds: Int = DEFAULT_QUERY_TIMEOUT_SECONDS,
    private val dispatcher: kotlinx.coroutines.CoroutineDispatcher = kotlinx.coroutines.Dispatchers.IO
) : JobStore {
    private val log = LoggerFactory.getLogger(JdbcJobStore::class.java)

    init {
        require(queryTimeoutSeconds > 0) { "queryTimeoutSeconds must be positive" }
    }
    
    private var _dialect: JdbcDialect? = dialect
    private val dialectMutex = Mutex()

    private suspend fun getDialect(): JdbcDialect {
        _dialect?.let { return it }
        return dialectMutex.withLock {
            _dialect ?: inJdbcContext {
                resolveDialect(dataSource)
            }.also { resolved ->
                _dialect = resolved
            }
        }
    }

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

    private suspend fun <T> inJdbcContext(block: suspend () -> T): T {
        return kotlinx.coroutines.withContext(dispatcher) {
            block()
        }
    }

    private fun java.sql.Connection.prepareStatementWithTimeout(sql: String): java.sql.PreparedStatement {
        val stmt = prepareStatement(sql)
        stmt.queryTimeout = queryTimeoutSeconds
        return stmt
    }

    private fun <T> inTransaction(block: (java.sql.Connection) -> T): T {
        return dataSource.connection.use { conn ->
            val originalAutoCommit = conn.autoCommit
            conn.autoCommit = false
            try {
                val result = block(conn)
                conn.commit()
                result
            } catch (e: Exception) {
                conn.rollback()
                throw e
            } finally {
                conn.autoCommit = originalAutoCommit
            }
        }
    }

    private fun <T> withWriteConnection(block: (java.sql.Connection) -> T): T {
        return dataSource.connection.use { conn ->
            val result = block(conn)
            commitIfNeeded(conn)
            result
        }
    }

    private fun commitIfNeeded(conn: java.sql.Connection) {
        if (!conn.autoCommit) {
            conn.commit()
        }
    }

    suspend fun migrate() = inJdbcContext {
        var sql = this::class.java.getResource("/khrona_schema.sql")?.readText()
            ?: throw IllegalStateException("Schema file not found")
        
        val dialect = getDialect()
        if (dialect is OracleDialect) {
            sql = sql.replace("TEXT", "CLOB")
                .replace("IF NOT EXISTS", "") 
        }

        if (dialect is MySqlDialect) {
            // MySQL doesn't support IF NOT EXISTS for indexes in a simple way,
            // and MySQL TIMESTAMP rejects Instant.EPOCH ('1970-01-01 00:00:00' used by once()).
            sql = sql.replace("CREATE INDEX IF NOT EXISTS", "CREATE INDEX")
                .replace(" TIMESTAMP", " DATETIME(6)")
                .replace("DEFAULT CURRENT_TIMESTAMP", "DEFAULT CURRENT_TIMESTAMP(6)")
        }
        
        dataSource.connection.use { conn ->
            val originalAutoCommit = conn.autoCommit
            conn.autoCommit = false
            try {
                conn.createStatement().use { stmt ->
                    sql.split(";").forEach { part ->
                        val statement = part.trim()
                        if (statement.isNotEmpty()) {
                            try {
                                stmt.execute(statement)
                            } catch (e: Exception) {
                                if (isIgnorableMigrationError(statement, e)) {
                                    log.debug("Idempotent migration step already applied, skipping: {}", statement)
                                } else {
                                    throw e
                                }
                            }
                        }
                    }

                    if (dialect is MySqlDialect) {
                        val alterStatements = listOf(
                            "ALTER TABLE khrona_executions MODIFY scheduled_at DATETIME(6) NOT NULL",
                            "ALTER TABLE khrona_executions MODIFY started_at DATETIME(6) NULL",
                            "ALTER TABLE khrona_executions MODIFY completed_at DATETIME(6) NULL",
                            "ALTER TABLE khrona_executions MODIFY claimed_at DATETIME(6) NULL",
                            "ALTER TABLE khrona_executions MODIFY expires_at DATETIME(6) NULL",
                            "ALTER TABLE khrona_executions MODIFY created_at DATETIME(6) NULL DEFAULT CURRENT_TIMESTAMP(6)",
                            "ALTER TABLE khrona_jobs MODIFY created_at DATETIME(6) NULL DEFAULT CURRENT_TIMESTAMP(6)"
                        )
                        alterStatements.forEach { statement ->
                            try {
                                stmt.execute(statement)
                            } catch (e: Exception) {
                                if (isIgnorableMigrationError(statement, e)) {
                                    log.debug("Idempotent column modification already applied, skipping: {}", statement)
                                } else {
                                    throw e
                                }
                            }
                        }
                    }
                }
                conn.commit()
            } catch (e: Exception) {
                conn.rollback()
                throw e
            } finally {
                conn.autoCommit = originalAutoCommit
            }
        }
    }

    private fun isIgnorableMigrationError(statement: String, error: Exception): Boolean {
        val message = error.message.orEmpty()
        val isCreateIndex = statement.startsWith("CREATE INDEX", ignoreCase = true)
        val isCreateTable = statement.startsWith("CREATE TABLE", ignoreCase = true)
        return (isCreateIndex && (
            message.contains("already exists", ignoreCase = true) ||
                message.contains("Duplicate key name", ignoreCase = true)
            )) ||
            ((isCreateIndex || isCreateTable) && message.contains("ORA-00955", ignoreCase = true))
    }

    override suspend fun saveJob(job: JobDefinition): Unit = inJdbcContext {
        val dialect = getDialect()
        inTransaction { conn ->
            val existingSeededId = readSeededExecutionId(conn, job.id)
            conn.prepareStatementWithTimeout(dialect.upsertJobSql()).use { stmt ->
                stmt.setString(1, job.id)
                stmt.setString(2, encodeJobDefinitionJson(job, existingSeededId))
                stmt.executeUpdate()
            }
        }
    }

    override suspend fun registerJobDefinition(job: JobDefinition): JobDefinition = inJdbcContext {
        val dialect = getDialect()
        inTransaction { conn ->
            val existingJson = selectJobDefinitionJsonForUpdate(conn, job.id)
            val existingJob = existingJson?.let { json.decodeFromString<JobDefinition>(it) }
            val existingSeededId = existingJson?.let { extractSeededExecutionId(it) }
            val effective = JobStore.mergeRegisteredJobDefinition(existingJob, job)
            conn.prepareStatementWithTimeout(dialect.upsertJobSql()).use { stmt ->
                stmt.setString(1, job.id)
                stmt.setString(2, encodeJobDefinitionJson(effective, existingSeededId))
                stmt.executeUpdate()
            }
            effective
        }
    }

    override suspend fun getJob(jobId: String): JobDefinition? = inJdbcContext {
        dataSource.connection.use { conn ->
            val sql = "SELECT definition_json FROM khrona_jobs WHERE id = ?"
            conn.prepareStatementWithTimeout(sql).use { stmt ->
                stmt.setString(1, jobId)
                val rs = stmt.executeQuery()
                if (rs.next()) {
                    return@inJdbcContext json.decodeFromString<JobDefinition>(rs.getString("definition_json"))
                }
            }
        }
        return@inJdbcContext null
    }

    override suspend fun listJobs(): List<JobDefinition> = inJdbcContext {
        val jobs = mutableListOf<JobDefinition>()
        dataSource.connection.use { conn ->
            val sql = "SELECT definition_json FROM khrona_jobs"
            conn.prepareStatementWithTimeout(sql).use { stmt ->
                val rs = stmt.executeQuery()
                while (rs.next()) {
                    jobs.add(json.decodeFromString<JobDefinition>(rs.getString("definition_json")))
                }
            }
        }
        return@inJdbcContext jobs
    }

    override suspend fun saveExecution(execution: JobExecution): Unit = inJdbcContext {
        val dialect = getDialect()
        withWriteConnection { conn ->
            upsertExecution(conn, dialect, execution)
        }
    }

    override suspend fun seedInitialExecution(execution: JobExecution): Boolean = inJdbcContext {
        val dialect = getDialect()
        inTransaction { conn ->
            val jobDefinitionJson = selectJobDefinitionJsonForUpdate(conn, execution.jobId)
            if (jobDefinitionJson != null && isTombstonedJson(jobDefinitionJson)) {
                return@inTransaction false
            }
            val existingSeededId = jobDefinitionJson?.let { extractSeededExecutionId(it) }
            if (existingSeededId == execution.id.toString()) {
                return@inTransaction false
            }
            val existsSql = """
                SELECT id FROM khrona_executions
                WHERE id = ? OR (job_id = ? AND status IN ('PENDING', 'CLAIMED', 'RUNNING'))
            """.trimIndent()
            var matchedAny = false
            var matchedSameId = false
            conn.prepareStatementWithTimeout(existsSql).use { checkStmt ->
                checkStmt.setString(1, execution.id.toString())
                checkStmt.setString(2, execution.jobId)
                val rs = checkStmt.executeQuery()
                while (rs.next()) {
                    matchedAny = true
                    if (rs.getString(1) == execution.id.toString()) {
                        matchedSameId = true
                    }
                }
            }
            if ((!matchedAny || matchedSameId) && jobDefinitionJson != null) {
                val updatedJson = withSeededExecutionId(jobDefinitionJson, execution.id.toString())
                conn.prepareStatementWithTimeout(dialect.upsertJobSql()).use { jobStmt ->
                    jobStmt.setString(1, execution.jobId)
                    jobStmt.setString(2, updatedJson)
                    jobStmt.executeUpdate()
                }
            }
            if (matchedAny) {
                return@inTransaction false
            }
            upsertExecution(conn, dialect, execution)
            true
        }
    }

    private fun readSeededExecutionId(conn: java.sql.Connection, jobId: String): String? =
        selectJobDefinitionJsonForUpdate(conn, jobId)?.let { extractSeededExecutionId(it) }

    private fun selectJobDefinitionJsonForUpdate(conn: java.sql.Connection, jobId: String): String? {
        conn.prepareStatementWithTimeout("SELECT definition_json FROM khrona_jobs WHERE id = ? FOR UPDATE").use { stmt ->
            stmt.setString(1, jobId)
            stmt.executeQuery().use { rs ->
                return if (rs.next()) rs.getString("definition_json") else null
            }
        }
    }

    private fun extractSeededExecutionId(definitionJson: String): String? {
        val obj = json.parseToJsonElement(definitionJson) as? kotlinx.serialization.json.JsonObject ?: return null
        val primitive = obj[SEEDED_EXECUTION_ID_KEY] as? JsonPrimitive ?: return null
        return if (primitive.isString) primitive.content else null
    }

    private fun encodeJobDefinitionJson(job: JobDefinition, seededExecutionId: String?): String {
        val encoded = json.encodeToString(job)
        return if (seededExecutionId != null) withSeededExecutionId(encoded, seededExecutionId) else encoded
    }

    private fun withSeededExecutionId(definitionJson: String, seededExecutionId: String): String {
        val obj = json.parseToJsonElement(definitionJson) as kotlinx.serialization.json.JsonObject
        val updated = kotlinx.serialization.json.JsonObject(obj + (SEEDED_EXECUTION_ID_KEY to JsonPrimitive(seededExecutionId)))
        return json.encodeToString(kotlinx.serialization.json.JsonObject.serializer(), updated)
    }

    private fun utcCalendar(): Calendar = UTC_CALENDAR.get()

    private fun upsertExecution(conn: java.sql.Connection, dialect: JdbcDialect, execution: JobExecution) {
        conn.prepareStatementWithTimeout(dialect.upsertExecutionSql()).use { stmt ->
            stmt.setString(1, execution.id.toString())
            stmt.setString(2, execution.jobId)
            stmt.setString(3, execution.status.name)
            stmt.setTimestamp(4, Timestamp.from(execution.scheduledAt), utcCalendar())
            stmt.setInt(5, execution.attempt)
            
            val payloadJson = execution.payload?.let { 
                json.encodeToString(it.toJsonElement("$"))
            }
            stmt.setString(6, payloadJson)
            stmt.setString(7, execution.lockKey)
            stmt.setString(8, execution.correlationId)
            stmt.executeUpdate()
        }
    }

    override suspend fun updateExecutionStatus(
        id: UUID,
        status: ExecutionStatus,
        error: String?,
        workerId: String?
    ): Boolean = inJdbcContext {
        withWriteConnection { conn ->
            updateExecutionStatusInternal(conn, id, status, error, workerId)
        }
    }

    override suspend fun completeExecution(
        id: UUID,
        status: ExecutionStatus,
        error: String?,
        workerId: String?,
        nextExecution: JobExecution?
    ): Boolean = inJdbcContext {
        val dialect = getDialect()
        inTransaction { conn ->
            val allowNextExecution = nextExecution != null &&
                !isJobBlocked(conn, dialect, nextExecution.jobId, "follow-up scheduling") { it.tombstoned }
            val updated = updateExecutionStatusInternal(conn, id, status, error, workerId)
            if (updated && allowNextExecution) {
                upsertExecution(conn, dialect, nextExecution)
            }
            updated
        }
    }

    private fun updateExecutionStatusInternal(
        conn: java.sql.Connection,
        id: UUID,
        status: ExecutionStatus,
        error: String?,
        workerId: String?
    ): Boolean {
        val setClause = if (status == ExecutionStatus.PENDING) {
            "status = ?, error = ?, completed_at = ?, claimed_at = NULL, claimed_by = NULL, expires_at = NULL, started_at = NULL"
        } else {
            "status = ?, error = ?, completed_at = ?"
        }
        val whereClause = if (workerId != null) {
            "WHERE id = ? AND claimed_by = ? AND (status = 'CLAIMED' OR status = 'RUNNING')"
        } else {
            "WHERE id = ?"
        }
        val sql = "UPDATE khrona_executions SET $setClause $whereClause"
        conn.prepareStatementWithTimeout(sql).use { stmt ->
            stmt.setString(1, status.name)
            stmt.setString(2, error)
            stmt.setTimestamp(3, if (status.isTerminal) Timestamp.from(Instant.now()) else null, utcCalendar())
            stmt.setString(4, id.toString())
            if (workerId != null) {
                stmt.setString(5, workerId)
            }
            return stmt.executeUpdate() > 0
        }
    }

    override suspend fun getExecution(id: UUID): JobExecution? = inJdbcContext {
        dataSource.connection.use { conn ->
            val sql = "SELECT * FROM khrona_executions WHERE id = ?"
            conn.prepareStatementWithTimeout(sql).use { stmt ->
                stmt.setString(1, id.toString())
                val rs = stmt.executeQuery()
                if (rs.next()) {
                    return@inJdbcContext mapExecution(rs)
                }
            }
        }
        return@inJdbcContext null
    }

    override suspend fun listExecutions(query: JobExecutionQuery): List<JobExecution> = inJdbcContext {
        val statuses = query.statuses
        if (statuses != null && statuses.isEmpty()) return@inJdbcContext emptyList()
        val dialect = getDialect()
        val statusList = statuses?.toList().orEmpty()
        val sql = dialect.listExecutionsSql(
            hasJobId = query.jobId != null,
            statusCount = statusList.size,
            hasScheduledFrom = query.scheduledFrom != null,
            hasScheduledUntil = query.scheduledUntil != null
        )
        val executions = mutableListOf<JobExecution>()
        dataSource.connection.use { conn ->
            conn.prepareStatementWithTimeout(sql).use { stmt ->
                val nextParamIndex = bindExecutionQueryParams(stmt, query, statusList)
                stmt.setInt(nextParamIndex, query.limit)
                stmt.executeQuery().use { rs ->
                    while (rs.next()) {
                        executions.add(mapExecution(rs))
                    }
                }
            }
        }
        return@inJdbcContext executions
    }

    override suspend fun countExecutions(query: JobExecutionQuery): Long = inJdbcContext {
        val statuses = query.statuses
        if (statuses != null && statuses.isEmpty()) return@inJdbcContext 0L
        val dialect = getDialect()
        val statusList = statuses?.toList().orEmpty()
        val sql = dialect.countExecutionsSql(
            hasJobId = query.jobId != null,
            statusCount = statusList.size,
            hasScheduledFrom = query.scheduledFrom != null,
            hasScheduledUntil = query.scheduledUntil != null
        )
        dataSource.connection.use { conn ->
            conn.prepareStatementWithTimeout(sql).use { stmt ->
                bindExecutionQueryParams(stmt, query, statusList)
                stmt.executeQuery().use { rs ->
                    if (rs.next()) rs.getLong(1) else 0L
                }
            }
        }
    }

    override suspend fun checkHealth(): StoreHealth {
        val startNanos = System.nanoTime()
        return try {
            inJdbcContext {
                val dialect = getDialect()
                dataSource.connection.use { conn ->
                    conn.prepareStatementWithTimeout(dialect.healthCheckSql()).use { stmt ->
                        stmt.executeQuery().use { rs ->
                            rs.next()
                        }
                    }
                }
            }
            StoreHealth(
                status = HealthStatus.UP,
                latency = Duration.ofNanos((System.nanoTime() - startNanos).coerceAtLeast(0L))
            )
        } catch (ce: kotlinx.coroutines.CancellationException) {
            throw ce
        } catch (e: Exception) {
            StoreHealth(
                status = HealthStatus.DOWN,
                latency = Duration.ofNanos((System.nanoTime() - startNanos).coerceAtLeast(0L)),
                errorType = ErrorDiagnosticFormatter.typeName(e),
                detail = e.message
            )
        }
    }

    private fun bindExecutionQueryParams(
        stmt: java.sql.PreparedStatement,
        query: JobExecutionQuery,
        statusList: List<ExecutionStatus>
    ): Int {
        var paramIndex = 1
        query.jobId?.let { jobId ->
            stmt.setString(paramIndex++, jobId)
        }
        statusList.forEach { status ->
            stmt.setString(paramIndex++, status.name)
        }
        query.scheduledFrom?.let { from ->
            stmt.setTimestamp(paramIndex++, Timestamp.from(from), utcCalendar())
        }
        query.scheduledUntil?.let { until ->
            stmt.setTimestamp(paramIndex++, Timestamp.from(until), utcCalendar())
        }
        return paramIndex
    }

    override suspend fun listEligibleExecutions(now: Instant, limit: Int): List<JobExecution> =
        listEligibleExecutions(now, limit, null)

    override suspend fun listEligibleExecutions(
        now: Instant,
        limit: Int,
        jobIds: Set<String>?
    ): List<JobExecution> = inJdbcContext {
        if (limit <= 0 || (jobIds != null && jobIds.isEmpty())) return@inJdbcContext emptyList()
        val dialect = getDialect()
        val orderedJobIds = jobIds?.toList().orEmpty()
        val executions = mutableListOf<JobExecution>()
        val corruptRows = linkedMapOf<UUID, String?>()
        dataSource.connection.use { conn ->
            val sql = dialect.listEligibleExecutionsSql(orderedJobIds.size)
            // A legacy dialect inherits the overload that returns its original, unfiltered SQL.
            val bindsJobIds = orderedJobIds.isNotEmpty() && sql != dialect.listEligibleExecutionsSql()
            var queryLimit = limit
            var needsMoreRows: Boolean
            do {
                executions.clear()
                var rowsRead = 0
                conn.prepareStatementWithTimeout(sql).use { stmt ->
                    var paramIndex = 1
                    stmt.setTimestamp(paramIndex++, Timestamp.from(now), utcCalendar())
                    stmt.setTimestamp(paramIndex++, Timestamp.from(now), utcCalendar())
                    if (bindsJobIds) {
                        orderedJobIds.forEach { jobId ->
                            stmt.setString(paramIndex++, jobId)
                        }
                    }
                    stmt.setInt(paramIndex, queryLimit)
                    stmt.executeQuery().use { rs ->
                        while (executions.size < limit && rs.next()) {
                            rowsRead++
                            val idStr = rs.getString("id")
                            try {
                                val exec = mapExecution(rs)
                                if (bindsJobIds || jobIds == null || exec.jobId in jobIds) {
                                    executions.add(exec)
                                }
                            } catch (e: Exception) {
                                log.error("Quarantining corrupt execution row $idStr as DEAD_LETTERED", e)
                                corruptRows[UUID.fromString(idStr)] = e.message
                            }
                        }
                    }
                }
                // Expand the legacy query only until enough matching rows are found or it is exhausted.
                // Keep the returned batch bounded and avoid an unbounded query for small backlogs.
                needsMoreRows = !bindsJobIds && jobIds != null && executions.size < limit &&
                    rowsRead == queryLimit && queryLimit < Int.MAX_VALUE
                if (needsMoreRows) {
                    queryLimit = (queryLimit.toLong() * 2).coerceAtMost(Int.MAX_VALUE.toLong()).toInt()
                }
            } while (needsMoreRows)
            corruptRows.forEach { (id, errorMessage) ->
                updateExecutionStatusInternal(conn, id, ExecutionStatus.DEAD_LETTERED, errorMessage, null)
            }
            if (corruptRows.isNotEmpty()) {
                commitIfNeeded(conn)
            }
        }
        return@inJdbcContext executions
    }

    override suspend fun claimExecution(id: UUID, workerId: String, leaseDuration: Duration): Boolean = inJdbcContext {
        val dialect = getDialect()
        inTransaction { conn ->
            val jobId = findExecutionJobId(conn, id) ?: return@inTransaction false
            if (isJobBlocked(conn, dialect, jobId, "claim") { it.paused || it.tombstoned }) {
                return@inTransaction false
            }
            conn.prepareStatementWithTimeout(dialect.claimExecutionSql()).use { stmt ->
                val now = Instant.now()
                val expiresAt = now.plus(leaseDuration)
                stmt.setTimestamp(1, Timestamp.from(now), utcCalendar())
                stmt.setString(2, workerId)
                stmt.setTimestamp(3, Timestamp.from(expiresAt), utcCalendar())
                stmt.setTimestamp(4, Timestamp.from(now), utcCalendar())
                stmt.setString(5, id.toString())
                stmt.setTimestamp(6, Timestamp.from(now), utcCalendar())
                stmt.executeUpdate() > 0
            }
        }
    }

    private fun findExecutionJobId(conn: java.sql.Connection, id: UUID): String? {
        conn.prepareStatementWithTimeout("SELECT job_id FROM khrona_executions WHERE id = ?").use { stmt ->
            stmt.setString(1, id.toString())
            stmt.executeQuery().use { rs ->
                return if (rs.next()) rs.getString("job_id") else null
            }
        }
    }

    private fun isJobBlocked(
        conn: java.sql.Connection,
        dialect: JdbcDialect,
        jobId: String,
        actionLabel: String,
        predicate: (JobDefinition) -> Boolean
    ): Boolean {
        conn.prepareStatementWithTimeout(dialect.selectJobForClaimSql()).use { stmt ->
            stmt.setString(1, jobId)
            stmt.executeQuery().use { rs ->
                if (!rs.next()) return false
                val definitionJson = rs.getString("definition_json") ?: return false
                return isJobJsonBlocked(jobId, definitionJson, actionLabel, predicate)
            }
        }
    }

    /** Lenient tombstone probe: partial/legacy definition JSON without a `tombstoned: true` flag does not block seeding. */
    private fun isTombstonedJson(definitionJson: String): Boolean {
        val obj = json.parseToJsonElement(definitionJson) as? kotlinx.serialization.json.JsonObject ?: return false
        val primitive = obj["tombstoned"] as? JsonPrimitive ?: return false
        return !primitive.isString && primitive.content == "true"
    }

    private fun isJobJsonBlocked(
        jobId: String,
        definitionJson: String,
        actionLabel: String,
        predicate: (JobDefinition) -> Boolean
    ): Boolean = try {
        predicate(json.decodeFromString<JobDefinition>(definitionJson))
    } catch (e: Exception) {
        log.error("[$jobId] Refusing $actionLabel because job definition JSON could not be parsed", e)
        true
    }

    override suspend fun heartbeat(id: UUID, workerId: String, leaseDuration: Duration): Boolean = inJdbcContext {
        val dialect = getDialect()
        withWriteConnection { conn ->
            conn.prepareStatementWithTimeout(dialect.heartbeatSql()).use { stmt ->
                val now = Instant.now()
                val expiresAt = now.plus(leaseDuration)
                stmt.setTimestamp(1, Timestamp.from(expiresAt), utcCalendar())
                stmt.setString(2, id.toString())
                stmt.setString(3, workerId)
                stmt.setTimestamp(4, Timestamp.from(now), utcCalendar())
                stmt.executeUpdate() > 0
            }
        }
    }

    override suspend fun isLockHeld(lockKey: String, excludeExecutionId: UUID?): Boolean = inJdbcContext {
        val dialect = getDialect()
        dataSource.connection.use { conn ->
            val sql = dialect.isLockHeldSql(excludeExecutionId != null)
            conn.prepareStatementWithTimeout(sql).use { stmt ->
                stmt.setString(1, lockKey)
                stmt.setTimestamp(2, Timestamp.from(Instant.now()), utcCalendar())
                if (excludeExecutionId != null) {
                    stmt.setString(3, excludeExecutionId.toString())
                }
                val rs = stmt.executeQuery()
                return@inJdbcContext rs.next() && rs.getInt(1) > 0
            }
        }
    }

    override suspend fun resetExpiredExecutions(now: Instant): Int = inJdbcContext {
        val dialect = getDialect()
        withWriteConnection { conn ->
            conn.prepareStatementWithTimeout(dialect.resetExpiredExecutionsSql()).use { stmt ->
                stmt.setTimestamp(1, Timestamp.from(now), utcCalendar())
                stmt.executeUpdate()
            }
        }
    }

    override suspend fun supersedeExecutionsByLockKey(lockKey: String, excludeExecutionId: UUID?): List<UUID> = inJdbcContext {
        val superseded = mutableListOf<UUID>()
        inTransaction { conn ->
            val selectSql = buildString {
                append("SELECT id FROM khrona_executions WHERE lock_key = ? AND status IN ('CLAIMED', 'RUNNING')")
                if (excludeExecutionId != null) append(" AND id != ?")
                append(" FOR UPDATE")
            }
            conn.prepareStatementWithTimeout(selectSql).use { stmt ->
                stmt.setString(1, lockKey)
                if (excludeExecutionId != null) {
                    stmt.setString(2, excludeExecutionId.toString())
                }
                val rs = stmt.executeQuery()
                while (rs.next()) {
                    superseded.add(UUID.fromString(rs.getString("id")))
                }
            }

            if (superseded.isNotEmpty()) {
                val placeholders = superseded.joinToString(",") { "?" }
                val updateSql = "UPDATE khrona_executions SET status = ?, completed_at = ? WHERE id IN ($placeholders)"
                conn.prepareStatementWithTimeout(updateSql).use { stmt ->
                    stmt.setString(1, ExecutionStatus.SUPERSEDED.name)
                    stmt.setTimestamp(2, Timestamp.from(Instant.now()), utcCalendar())
                    superseded.forEachIndexed { index, id ->
                        stmt.setString(index + 3, id.toString())
                    }
                    stmt.executeUpdate()
                }
            }
        }
        return@inJdbcContext superseded
    }

    override suspend fun cleanupCompletedExecutions(
        before: Instant,
        statuses: Set<ExecutionStatus>,
        limit: Int
    ): Int = inJdbcContext {
        if (statuses.isEmpty() || limit <= 0) return@inJdbcContext 0
        val dialect = getDialect()
        val statusList = statuses.toList()
        if (dialect is OracleDialect) {
            return@inJdbcContext cleanupOracleWithSkipLocked(dialect, before, statusList, limit)
        }
        val sql = dialect.cleanupCompletedExecutionsSql(statusList.size)
        withWriteConnection { conn ->
            conn.prepareStatementWithTimeout(sql).use { stmt ->
                var paramIdx = 1
                statusList.forEach { status ->
                    stmt.setString(paramIdx++, status.name)
                }
                stmt.setTimestamp(paramIdx++, Timestamp.from(before), utcCalendar())
                stmt.setInt(paramIdx, limit)
                stmt.executeUpdate()
            }
        }
    }

    private fun cleanupOracleWithSkipLocked(
        dialect: OracleDialect,
        before: Instant,
        statusList: List<ExecutionStatus>,
        limit: Int
    ): Int {
        dataSource.connection.use { conn ->
            val originalAutoCommit = conn.autoCommit
            conn.autoCommit = false
            try {
                val idsToDelete = mutableListOf<String>()
                val selectSql = dialect.selectCompletedExecutionsForCleanupSql(statusList.size)
                conn.prepareStatementWithTimeout(selectSql).use { stmt ->
                    stmt.fetchSize = limit.coerceIn(1, 1000)
                    var paramIdx = 1
                    statusList.forEach { status ->
                        stmt.setString(paramIdx++, status.name)
                    }
                    stmt.setTimestamp(paramIdx, Timestamp.from(before), utcCalendar())
                    stmt.executeQuery().use { rs ->
                        while (rs.next() && idsToDelete.size < limit) {
                            idsToDelete.add(rs.getString(1))
                        }
                    }
                }
                val deleted = if (idsToDelete.isEmpty()) {
                    0
                } else {
                    conn.prepareStatementWithTimeout("DELETE FROM khrona_executions WHERE id = ?").use { deleteStmt ->
                        idsToDelete.forEach { id ->
                            deleteStmt.setString(1, id)
                            deleteStmt.addBatch()
                        }
                        deleteStmt.executeBatch().sumOf { count ->
                            when {
                                count > 0 -> count
                                count == java.sql.Statement.SUCCESS_NO_INFO -> 1
                                else -> 0
                            }
                        }
                    }
                }
                conn.commit()
                return deleted
            } catch (e: Exception) {
                conn.rollback()
                throw e
            } finally {
                conn.autoCommit = originalAutoCommit
            }
        }
    }

    override suspend fun replayDeadLetterExecution(
        deadLetterId: UUID,
        replayExecution: JobExecution,
        auditError: String?
    ): Boolean = inJdbcContext {
        require(replayExecution.status == ExecutionStatus.PENDING) { "replayExecution must have PENDING status" }
        val dialect = getDialect()
        inTransaction { conn ->
            var existingJobId: String? = null
            var existingStatus: String? = null
            conn.prepareStatementWithTimeout("SELECT job_id, status FROM khrona_executions WHERE id = ?").use { stmt ->
                stmt.setString(1, deadLetterId.toString())
                stmt.executeQuery().use { rs ->
                    if (rs.next()) {
                        existingJobId = rs.getString("job_id")
                        existingStatus = rs.getString("status")
                    }
                }
            }
            val jobId = existingJobId ?: return@inTransaction false
            if (existingStatus != ExecutionStatus.DEAD_LETTERED.name) return@inTransaction false
            if (jobId != replayExecution.jobId) return@inTransaction false
            if (isJobBlocked(conn, dialect, jobId, "DLQ replay") { it.tombstoned }) return@inTransaction false

            val replayExists = conn.prepareStatementWithTimeout("SELECT 1 FROM khrona_executions WHERE id = ?").use { stmt ->
                stmt.setString(1, replayExecution.id.toString())
                stmt.executeQuery().use { rs -> rs.next() }
            }
            if (replayExists) return@inTransaction false

            val updated = if (auditError != null) {
                val sql = "UPDATE khrona_executions SET status = 'REPLAYED', error = ?, completed_at = ? WHERE id = ? AND status = 'DEAD_LETTERED'"
                conn.prepareStatementWithTimeout(sql).use { stmt ->
                    stmt.setString(1, auditError)
                    stmt.setTimestamp(2, Timestamp.from(Instant.now()), utcCalendar())
                    stmt.setString(3, deadLetterId.toString())
                    stmt.executeUpdate() > 0
                }
            } else {
                val sql = "UPDATE khrona_executions SET status = 'REPLAYED', completed_at = ? WHERE id = ? AND status = 'DEAD_LETTERED'"
                conn.prepareStatementWithTimeout(sql).use { stmt ->
                    stmt.setTimestamp(1, Timestamp.from(Instant.now()), utcCalendar())
                    stmt.setString(2, deadLetterId.toString())
                    stmt.executeUpdate() > 0
                }
            }
            if (!updated) return@inTransaction false

            upsertExecution(conn, dialect, replayExecution)
            true
        }
    }

    override suspend fun cancelPendingExecutions(
        jobId: String,
        error: String?
    ): List<UUID> = inJdbcContext {
        inTransaction { conn ->
            val pendingIds = mutableListOf<UUID>()
            conn.prepareStatementWithTimeout("SELECT id FROM khrona_executions WHERE job_id = ? AND status = 'PENDING'").use { stmt ->
                stmt.setString(1, jobId)
                stmt.executeQuery().use { rs ->
                    while (rs.next()) {
                        pendingIds.add(UUID.fromString(rs.getString("id")))
                    }
                }
            }
            if (pendingIds.isEmpty()) return@inTransaction emptyList()
            val now = Timestamp.from(Instant.now())
            val cancelledIds = mutableListOf<UUID>()
            val sql = if (error != null) {
                "UPDATE khrona_executions SET status = 'CANCELLED', error = ?, completed_at = ? WHERE id = ? AND status = 'PENDING'"
            } else {
                "UPDATE khrona_executions SET status = 'CANCELLED', completed_at = ? WHERE id = ? AND status = 'PENDING'"
            }
            conn.prepareStatementWithTimeout(sql).use { stmt ->
                for (id in pendingIds) {
                    if (error != null) {
                        stmt.setString(1, error)
                        stmt.setTimestamp(2, now, utcCalendar())
                        stmt.setString(3, id.toString())
                    } else {
                        stmt.setTimestamp(1, now, utcCalendar())
                        stmt.setString(2, id.toString())
                    }
                    if (stmt.executeUpdate() > 0) {
                        cancelledIds.add(id)
                    }
                }
            }
            cancelledIds
        }
    }

    override suspend fun deleteJob(jobId: String): Boolean = inJdbcContext {
        inTransaction { conn ->
            conn.prepareStatementWithTimeout("DELETE FROM khrona_jobs WHERE id = ?").use { stmt ->
                stmt.setString(1, jobId)
                stmt.executeUpdate() > 0
            }
        }
    }

    private fun Any?.toJsonElement(path: String): kotlinx.serialization.json.JsonElement {
        return when (this) {
            null -> kotlinx.serialization.json.JsonNull
            is Number -> {
                if (!this.toDouble().isFinite()) throw IllegalArgumentException("Unsupported numeric value at $path: $this")
                kotlinx.serialization.json.JsonPrimitive(this)
            }
            is Boolean -> kotlinx.serialization.json.JsonPrimitive(this)
            is String -> kotlinx.serialization.json.JsonPrimitive(this)
            is Map<*, *> -> {
                val map = this.map { 
                    val key = it.key as? String 
                        ?: throw IllegalArgumentException("Unsupported map key type at $path: ${it.key?.javaClass?.name ?: "null"} (only String keys are supported)")
                    key to it.value.toJsonElement("$path.$key") 
                }.toMap()
                kotlinx.serialization.json.JsonObject(map)
            }
            is Iterable<*> -> {
                val list = this.mapIndexed { index, e -> e.toJsonElement("$path[$index]") }
                kotlinx.serialization.json.JsonArray(list)
            }
            else -> throw IllegalArgumentException("Unsupported payload type at $path: ${this.javaClass.name}")
        }
    }

    private fun kotlinx.serialization.json.JsonElement.toAny(): Any? {
        return when (this) {
            is kotlinx.serialization.json.JsonNull -> null
            is kotlinx.serialization.json.JsonPrimitive -> {
                if (isString) content
                else if (content == "true" || content == "false") content.toBoolean()
                else content.toLongOrNull() ?: content.toDoubleOrNull() ?: content
            }
            is kotlinx.serialization.json.JsonObject -> mapValues { it.value.toAny() }
            is kotlinx.serialization.json.JsonArray -> map { it.toAny() }
        }
    }

    private fun mapExecution(rs: ResultSet): JobExecution {
        val idStr = rs.getString("id")
        val payloadJson = rs.getString("payload_json")
        val payload = payloadJson?.let {
            try {
                val element = json.parseToJsonElement(it)
                element.toAny()
            } catch (e: Exception) {
                throw IllegalStateException("Failed to parse payload_json for execution $idStr", e)
            }
        }
        
        return JobExecution(
            id = UUID.fromString(idStr),
            jobId = rs.getString("job_id"),
            status = ExecutionStatus.valueOf(rs.getString("status")),
            scheduledAt = rs.getTimestamp("scheduled_at", utcCalendar()).toInstant(),
            startedAt = rs.getTimestamp("started_at", utcCalendar())?.toInstant(),
            completedAt = rs.getTimestamp("completed_at", utcCalendar())?.toInstant(),
            expiresAt = rs.getTimestamp("expires_at", utcCalendar())?.toInstant(),
            attempt = rs.getInt("attempt"),
            workerId = rs.getString("claimed_by"),
            lockKey = rs.getString("lock_key"),
            error = rs.getString("error"),
            payload = payload,
            correlationId = rs.getString("correlation_id")
        )
    }

    companion object {
        const val DEFAULT_QUERY_TIMEOUT_SECONDS = 30
        private const val SEEDED_EXECUTION_ID_KEY = "_seededExecutionId"
        private val UTC_TIME_ZONE: TimeZone = TimeZone.getTimeZone("UTC")
        private val UTC_CALENDAR: ThreadLocal<Calendar> = ThreadLocal.withInitial {
            Calendar.getInstance(UTC_TIME_ZONE)
        }

        fun resolveDialect(dataSource: DataSource): JdbcDialect {
            return dataSource.connection.use { conn ->
                val name = conn.metaData.databaseProductName.lowercase()
                when {
                    name.contains("postgresql") -> PostgresDialect()
                    name.contains("mysql") || name.contains("mariadb") -> MySqlDialect()
                    name.contains("oracle") -> OracleDialect()
                    name.contains("h2") -> H2Dialect()
                    else -> H2Dialect() 
                }
            }
        }
    }
}
