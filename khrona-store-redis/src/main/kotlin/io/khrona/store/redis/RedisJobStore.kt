package io.khrona.store.redis

import io.khrona.core.CronTrigger
import io.khrona.core.ErrorDiagnosticFormatter
import io.khrona.core.ExecutionStatus
import io.khrona.core.HealthStatus
import io.khrona.core.IntervalTrigger
import io.khrona.core.JobDefinition
import io.khrona.core.JobExecution
import io.khrona.core.JobExecutionQuery
import io.khrona.core.JobStore
import io.khrona.core.OneTimeTrigger
import io.khrona.core.PayloadCodec
import io.khrona.core.StoreHealth
import io.khrona.core.Trigger
import io.lettuce.core.ClientOptions
import io.lettuce.core.RedisException
import io.lettuce.core.RedisURI
import io.lettuce.core.RedisClient
import io.lettuce.core.ScriptOutputType
import io.lettuce.core.TimeoutOptions
import io.lettuce.core.api.StatefulRedisConnection
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.Serializable
import kotlinx.serialization.decodeFromString
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlinx.serialization.modules.SerializersModule
import kotlinx.serialization.modules.polymorphic
import kotlinx.serialization.modules.subclass
import org.slf4j.LoggerFactory
import java.time.Duration
import java.time.Instant
import java.util.UUID

data class RedisJobStoreConfig(
    val redisUri: String,
    val namespace: String = "khrona",
    val commandTimeout: Duration = Duration.ofSeconds(5),
    val autoReconnect: Boolean = true,
    val requestQueueSize: Int = 10_000,
    val shutdownQuietPeriod: Duration = Duration.ofMillis(100),
    val shutdownTimeout: Duration = Duration.ofSeconds(2)
) {
    init {
        require(redisUri.isNotBlank()) { "redisUri must not be blank" }
        require(namespace.isNotBlank()) { "namespace must not be blank" }
        require(!commandTimeout.isNegative && !commandTimeout.isZero) { "commandTimeout must be positive" }
        require(requestQueueSize > 0) { "requestQueueSize must be positive" }
        require(!shutdownQuietPeriod.isNegative) { "shutdownQuietPeriod must not be negative" }
        require(!shutdownTimeout.isNegative && !shutdownTimeout.isZero) { "shutdownTimeout must be positive" }
    }

    companion object {
        /**
         * Returns a Redis Cluster-safe namespace wrapped in a hash tag (`{...}`) so all keys
         * generated for this store map to the same Redis Cluster hash slot.
         *
         * Note: This ensures single-slot key hashing for multi-key Lua scripts. [RedisJobStore]
         * currently connects via a single-endpoint [RedisClient] (compatible with standalone Redis
         * or a single-slot cluster proxy/endpoint).
         */
        fun clusterNamespace(namespace: String): String {
            require(namespace.isNotBlank()) { "namespace must not be blank" }
            if (namespace.contains('{') || namespace.contains('}')) {
                val open = namespace.indexOf('{')
                val close = namespace.indexOf('}', open + 1)
                require(open >= 0 && close > open + 1 && namespace.substring(open + 1, close).isNotBlank()) {
                    "namespace contains a malformed hash tag: $namespace"
                }
                return namespace
            }
            return "{$namespace}"
        }
    }
}

class KhronaRedisOomException(message: String, cause: Throwable) : RuntimeException(message, cause)

class RedisJobStore private constructor(
    private val client: RedisClient,
    private val connection: StatefulRedisConnection<String, String>,
    namespace: String,
    private val ownsClient: Boolean,
    private val config: RedisJobStoreConfig? = null
) : JobStore, AutoCloseable {
    constructor(config: RedisJobStoreConfig) : this(
        client = createClient(config),
        namespace = config.namespace,
        ownsClient = true,
        config = config
    )

    constructor(redisUri: String, namespace: String = "khrona") : this(
        config = RedisJobStoreConfig(redisUri = redisUri, namespace = namespace)
    )

    constructor(client: RedisClient, namespace: String = "khrona") : this(
        client = client,
        namespace = namespace,
        ownsClient = false
    )

    private constructor(
        client: RedisClient,
        namespace: String,
        ownsClient: Boolean,
        config: RedisJobStoreConfig? = null
    ) : this(
        client = client,
        connection = client.connect(),
        namespace = namespace,
        ownsClient = ownsClient,
        config = config
    )

    private val keys = RedisKeys(namespace)
    private val commands = connection.sync()

    override suspend fun saveJob(job: JobDefinition): Unit = inRedisContext {
        commands.hset(keys.jobs, job.id, json.encodeToString(job))
    }

    override suspend fun registerJobDefinition(job: JobDefinition): JobDefinition = inRedisContext {
        // Optimistic compare-and-set: the script only writes when the stored definition is
        // unchanged since it was read, so concurrent pause/tombstone flags are never lost.
        var result: JobDefinition? = null
        while (result == null) {
            val existingRaw = commands.hget(keys.jobs, job.id)
            val existing = existingRaw?.let { json.decodeFromString<JobDefinition>(it) }
            val effective = JobStore.mergeRegisteredJobDefinition(existing, job)
            val applied = commands.eval<Long>(
                REGISTER_JOB_SCRIPT,
                ScriptOutputType.INTEGER,
                arrayOf(keys.jobs),
                job.id,
                existingRaw ?: "",
                json.encodeToString(effective)
            ) == 1L
            if (applied) result = effective
        }
        result
    }

    override suspend fun getJob(jobId: String): JobDefinition? = inRedisContext {
        commands.hget(keys.jobs, jobId)?.let { json.decodeFromString<JobDefinition>(it) }
    }

    override suspend fun listJobs(): List<JobDefinition> = inRedisContext {
        commands.hvals(keys.jobs).map { json.decodeFromString<JobDefinition>(it) }
    }

    override suspend fun saveExecution(execution: JobExecution): Unit = inRedisContext {
        saveStoredExecution(execution.toStored())
    }

    override suspend fun saveExecutionIfAbsent(execution: JobExecution): Boolean = inRedisContext {
        saveStoredExecution(execution.toStored(), ifAbsent = true)
    }

    override suspend fun seedInitialExecution(execution: JobExecution): Boolean = inRedisContext {
        val stored = execution.toStored()
        commands.eval<Long>(
            SEED_INITIAL_EXECUTION_SCRIPT,
            ScriptOutputType.INTEGER,
            arrayOf(
                keys.executions,
                keys.pending,
                keys.claimed,
                keys.running,
                keys.seededExecutions,
                keys.jobs,
                keys.jobPending(stored.jobId),
                keys.jobActive(stored.jobId)
            ),
            stored.id,
            stored.jobId,
            json.encodeToString(stored),
            stored.scheduledAt.toScore().toString()
        ) == 1L
    }

    override suspend fun updateExecutionStatus(
        id: UUID,
        status: ExecutionStatus,
        error: String?,
        workerId: String?
    ): Boolean = completeExecution(id, status, error, workerId, null)

    override suspend fun completeExecution(
        id: UUID,
        status: ExecutionStatus,
        error: String?,
        workerId: String?,
        nextExecution: JobExecution?
    ): Boolean = inRedisContext {
        val nextStored = nextExecution?.toStored()
        val current = getStoredExecution(id) ?: return@inRedisContext false
        val completedAt = if (status.isTerminal) Instant.now().toString() else current.completedAt ?: ""
        commands.eval<Long>(
            UPDATE_EXECUTION_STATUS_SCRIPT,
            ScriptOutputType.INTEGER,
            arrayOf(keys.executions, keys.pending, keys.claimed, keys.running, keys.executionLocks(id.toString()), keys.jobs),
            id.toString(),
            status.name,
            error ?: "",
            status.isTerminal.toString(),
            completedAt,
            current.scheduledAt.toScore().toString(),
            keys.lockPrefix,
            keys.claimLockPrefix,
            workerId ?: "",
            nextStored?.id ?: "",
            nextStored?.let { json.encodeToString(it) } ?: "",
            nextStored?.scheduledAt?.toScore()?.toString() ?: "",
            nextStored?.jobId ?: "",
            keys.jobPendingPrefix,
            keys.jobActivePrefix
        ) == 1L
    }

    override suspend fun getExecution(id: UUID): JobExecution? = inRedisContext {
        getStoredExecution(id)?.toExecution()
    }

    override suspend fun listExecutions(query: JobExecutionQuery): List<JobExecution> = inRedisContext {
        val statuses = query.statuses
        if (statuses != null && statuses.isEmpty()) return@inRedisContext emptyList()
        val matched = mutableListOf<JobExecution>()
        forEachUniqueExecution { execution ->
            if (query.matches(execution)) {
                matched.add(execution)
            }
        }
        matched.sortedWith(JobExecutionQuery.NEWEST_FIRST_COMPARATOR).take(query.limit)
    }

    override suspend fun countExecutions(query: JobExecutionQuery): Long = inRedisContext {
        val statuses = query.statuses
        if (statuses != null && statuses.isEmpty()) return@inRedisContext 0L
        var count = 0L
        forEachUniqueExecution { execution ->
            if (query.matches(execution)) {
                count++
            }
        }
        count
    }

    override suspend fun checkHealth(): StoreHealth {
        val startNanos = System.nanoTime()
        return try {
            val pong = inRedisContext { commands.ping() }
            val latency = Duration.ofNanos((System.nanoTime() - startNanos).coerceAtLeast(0L))
            if (pong.equals("PONG", ignoreCase = true)) {
                StoreHealth(HealthStatus.UP, latency)
            } else {
                StoreHealth(HealthStatus.DOWN, latency, detail = "Unexpected PING response: $pong")
            }
        } catch (ce: CancellationException) {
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

    private fun forEachUniqueExecution(action: (JobExecution) -> Unit) {
        val seenIds = HashSet<String>()
        var cursor = io.lettuce.core.ScanCursor.INITIAL
        do {
            val scanResult = commands.hscan(
                keys.executions,
                cursor,
                io.lettuce.core.ScanArgs.Builder.limit(1_000L)
            )
            cursor = scanResult
            scanResult.map.forEach { (id, raw) ->
                if (seenIds.add(id)) {
                    action(json.decodeFromString<StoredExecution>(raw).toExecution())
                }
            }
        } while (!cursor.isFinished)
    }

    override suspend fun listEligibleExecutions(now: Instant, limit: Int): List<JobExecution> =
        listEligibleExecutions(now, limit, null)

    override suspend fun listEligibleExecutions(
        now: Instant,
        limit: Int,
        jobIds: Set<String>?
    ): List<JobExecution> = inRedisContext {
        if (limit <= 0 || (jobIds != null && jobIds.isEmpty())) return@inRedisContext emptyList()
        val args = buildList {
            add(now.toScore())
            add(limit.toString())
            jobIds?.forEach { add(it) }
        }.toTypedArray()
        val rawJsons = commands.eval<List<String>>(
            LIST_ELIGIBLE_SCRIPT,
            ScriptOutputType.MULTI,
            arrayOf(keys.executions, keys.pending, keys.claimed, keys.running),
            *args
        )

        rawJsons.mapNotNull { raw ->
            try {
                json.decodeFromString<StoredExecution>(raw).toExecution()
            } catch (e: Exception) {
                log.warn("Skipping corrupt execution JSON in listEligibleExecutions: {}", raw.take(200), e)
                extractExecutionId(raw)?.let { corruptId ->
                    removeFromIndexes(corruptId)
                }
                null
            }
        }
            .filter { execution ->
                val expiresAt = execution.expiresAt
                execution.scheduledAt <= now &&
                    (execution.status == ExecutionStatus.PENDING ||
                        ((execution.status == ExecutionStatus.CLAIMED || execution.status == ExecutionStatus.RUNNING) &&
                            expiresAt != null &&
                            expiresAt <= now))
            }
            .take(limit)
    }

    override suspend fun claimExecution(id: UUID, workerId: String, leaseDuration: Duration): Boolean = inRedisContext {
        val now = Instant.now()
        val expiresAt = now.plus(leaseDuration)
        val claimed = commands.eval<Long>(
            CLAIM_EXECUTION_SCRIPT,
            ScriptOutputType.INTEGER,
            arrayOf(
                keys.executions,
                keys.pending,
                keys.claimed,
                keys.running,
                keys.claimLock(id.toString()),
                keys.executionLocks(id.toString()),
                keys.jobs
            ),
            id.toString(),
            workerId,
            now.toString(),
            expiresAt.toString(),
            now.toEpochMilli().toString(),
            expiresAt.toEpochMilli().toString(),
            leaseDuration.toRedisTtlMillis().toString(),
            keys.lockPrefix,
            keys.jobPendingPrefix,
            keys.jobActivePrefix
        )
        claimed == 1L
    }

    override suspend fun heartbeat(id: UUID, workerId: String, leaseDuration: Duration): Boolean = inRedisContext {
        val now = Instant.now()
        val expiresAt = now.plus(leaseDuration)
        commands.eval<Long>(
            HEARTBEAT_EXECUTION_SCRIPT,
            ScriptOutputType.INTEGER,
            arrayOf(keys.executions, keys.claimed, keys.running, keys.claimLock(id.toString())),
            id.toString(),
            workerId,
            expiresAt.toString(),
            expiresAt.toEpochMilli().toString(),
            now.toEpochMilli().toString(),
            leaseDuration.toRedisTtlMillis().toString()
        ) == 1L
    }

    override suspend fun isLockHeld(lockKey: String, excludeExecutionId: UUID?): Boolean = inRedisContext {
        val now = Instant.now()
        commands.eval<Long>(
            IS_LOCK_HELD_SCRIPT,
            ScriptOutputType.INTEGER,
            arrayOf(keys.executions, keys.lock(lockKey), keys.claimed, keys.running),
            excludeExecutionId?.toString() ?: "",
            now.toEpochMilli().toString(),
            keys.executionLocksPrefix
        ) == 1L
    }

    override suspend fun resetExpiredExecutions(now: Instant): Int = inRedisContext {
        val ids = commands.eval<List<String>>(
            LIST_EXPIRED_SCRIPT,
            ScriptOutputType.MULTI,
            arrayOf(keys.claimed, keys.running),
            now.toScore()
        )

        var count = 0
        ids.distinct().forEach { id ->
            val executionId = UUID.fromString(id)
            val current = getStoredExecution(executionId)
            if (current == null) {
                removeFromIndexes(id)
                return@forEach
            }
            val status = ExecutionStatus.valueOf(current.status)
            if ((status == ExecutionStatus.CLAIMED || status == ExecutionStatus.RUNNING) &&
                current.expiresAt?.let { Instant.parse(it) <= now } == true
            ) {
                val reset = commands.eval<Long>(
                    RESET_EXPIRED_EXECUTION_SCRIPT,
                    ScriptOutputType.INTEGER,
                    arrayOf(
                        keys.executions,
                        keys.pending,
                        keys.claimed,
                        keys.running,
                        keys.executionLocks(id),
                        keys.claimLock(id)
                    ),
                    id,
                    now.toEpochMilli().toString(),
                    current.scheduledAt.toScore().toString(),
                    keys.jobPendingPrefix,
                    keys.jobActivePrefix
                )
                if (reset == 1L) {
                    count++
                }
            }
        }
        count
    }

    override suspend fun supersedeExecutionsByLockKey(lockKey: String, excludeExecutionId: UUID?): List<UUID> = inRedisContext {
        commands.eval<List<String>>(
            SUPERSEDE_BY_LOCK_SCRIPT,
            ScriptOutputType.MULTI,
            arrayOf(keys.executions, keys.lock(lockKey), keys.claimed, keys.running),
            excludeExecutionId?.toString() ?: "",
            Instant.now().toString(),
            keys.executionLocksPrefix,
            keys.claimLockPrefix,
            keys.jobPendingPrefix,
            keys.jobActivePrefix
        ).map { UUID.fromString(it) }
    }

    override suspend fun cleanupCompletedExecutions(
        before: Instant,
        statuses: Set<ExecutionStatus>,
        limit: Int
    ): Int = inRedisContext {
        if (statuses.isEmpty() || limit <= 0) return@inRedisContext 0
        val lockToken = UUID.randomUUID().toString()
        val acquired = commands.set(
            keys.cleanupLock,
            lockToken,
            io.lettuce.core.SetArgs.Builder.nx().px(CLEANUP_LOCK_TTL_MS)
        ) == "OK"
        if (!acquired) return@inRedisContext 0

        try {
            var cursor = io.lettuce.core.ScanCursor.INITIAL
            val toDelete = mutableListOf<String>()
            val statusNames = statuses.map { it.name }.toSet()
            do {
                val scanResult = commands.hscan(
                    keys.executions,
                    cursor,
                    io.lettuce.core.ScanArgs.Builder.limit(limit.toLong().coerceIn(100L, 1_000L))
                )
                cursor = scanResult
                for ((id, jsonStr) in scanResult.map) {
                    val stored = try { json.decodeFromString<StoredExecution>(jsonStr) } catch (_: Exception) { null }
                    if (stored != null && stored.status in statusNames) {
                        val completedAt = stored.completedAt?.let { try { Instant.parse(it) } catch (_: Exception) { null } }
                        if (completedAt != null && completedAt < before) {
                            toDelete.add(id)
                            if (toDelete.size >= limit) break
                        }
                    }
                }
            } while (!cursor.isFinished && toDelete.size < limit)

            if (toDelete.isNotEmpty()) {
                var totalDeleted = 0
                for (chunk in toDelete.chunked(500)) {
                    val deleted = commands.eval<Long>(
                        CLEANUP_BATCH_SCRIPT,
                        ScriptOutputType.INTEGER,
                        arrayOf(keys.executions, keys.pending, keys.claimed, keys.running),
                        keys.executionLocksPrefix,
                        keys.claimLockPrefix,
                        keys.jobPendingPrefix,
                        keys.jobActivePrefix,
                        *chunk.toTypedArray()
                    )
                    totalDeleted += deleted.toInt()
                }
                totalDeleted
            } else {
                0
            }
        } finally {
            commands.eval<Long>(
                RELEASE_CLEANUP_LOCK_SCRIPT,
                ScriptOutputType.INTEGER,
                arrayOf(keys.cleanupLock),
                lockToken
            )
        }
    }

    override suspend fun replayDeadLetterExecution(
        deadLetterId: UUID,
        replayExecution: JobExecution,
        auditError: String?
    ): Boolean {
        require(replayExecution.status == ExecutionStatus.PENDING) { "replayExecution must have PENDING status" }
        return inRedisContext {
            val replayStored = replayExecution.toStored()
            val hasAuditError = if (auditError != null) "1" else "0"
            commands.eval<Long>(
                REPLAY_DEAD_LETTER_SCRIPT,
                ScriptOutputType.INTEGER,
                arrayOf(keys.executions, keys.pending, keys.jobs),
                deadLetterId.toString(),
                replayStored.id,
                replayStored.jobId,
                json.encodeToString(replayStored),
                replayExecution.scheduledAt.toScore(),
                Instant.now().toString(),
                auditError ?: "",
                hasAuditError,
                keys.jobPendingPrefix
            ) == 1L
        }
    }

    override suspend fun cancelPendingExecutions(
        jobId: String,
        error: String?
    ): List<UUID> = inRedisContext {
        val hasError = if (error != null) "1" else "0"
        commands.eval<List<String>>(
            CANCEL_PENDING_BY_JOB_SCRIPT,
            ScriptOutputType.MULTI,
            arrayOf(keys.executions, keys.pending, keys.jobPending(jobId)),
            jobId,
            Instant.now().toString(),
            error ?: "",
            hasError,
            keys.claimLockPrefix
        ).map { UUID.fromString(it) }
    }

    override suspend fun deleteJob(jobId: String): Boolean = inRedisContext {
        commands.eval<Long>(
            DELETE_JOB_SCRIPT,
            ScriptOutputType.INTEGER,
            arrayOf(keys.jobs, keys.seededExecutions),
            jobId
        ) == 1L
    }

    override fun close() {
        connection.close()
        if (ownsClient) {
            if (config != null) {
                client.shutdown(config.shutdownQuietPeriod, config.shutdownTimeout)
            } else {
                client.shutdown()
            }
        }
    }

    private fun saveStoredExecution(execution: StoredExecution, ifAbsent: Boolean = false): Boolean {
        val expiresScore = execution.expiresAt?.toScore()?.toString() ?: ""
        val ttlMillis = execution.expiresAt?.let { Instant.parse(it).ttlFromNowMillis().toString() } ?: ""
        val lockIndex = execution.lockKey?.let { keys.lock(it) } ?: ""
        val result = commands.eval<Long>(
            SAVE_EXECUTION_SCRIPT,
            ScriptOutputType.INTEGER,
            arrayOf(
                keys.executions,
                keys.pending,
                keys.claimed,
                keys.running,
                keys.executionLocks(execution.id),
                keys.claimLock(execution.id),
                keys.jobPending(execution.jobId),
                keys.jobActive(execution.jobId)
            ),
            execution.id,
            json.encodeToString(execution),
            execution.status,
            execution.scheduledAt.toScore().toString(),
            expiresScore,
            ttlMillis,
            lockIndex,
            if (ifAbsent) "1" else "0"
        )
        return result == 1L
    }

    private fun getStoredExecution(id: UUID): StoredExecution? {
        val raw = commands.hget(keys.executions, id.toString()) ?: return null
        return try {
            json.decodeFromString<StoredExecution>(raw)
        } catch (e: Exception) {
            log.warn("Skipping corrupt execution JSON for execution {}: {}", id, raw.take(200), e)
            null
        }
    }

    internal fun extractExecutionId(raw: String): String? = try {
        val obj = json.parseToJsonElement(raw) as? kotlinx.serialization.json.JsonObject
        val primitive = obj?.get("id") as? kotlinx.serialization.json.JsonPrimitive
        if (primitive != null && primitive.isString) primitive.content else null
    } catch (_: Exception) {
        null
    }

    private fun removeFromIndexes(id: String) {
        commands.zrem(keys.pending, id)
        commands.zrem(keys.claimed, id)
        commands.zrem(keys.running, id)
        commands.smembers(keys.executionLocks(id)).forEach { lockKey ->
            commands.srem(lockKey, id)
        }
        commands.del(keys.executionLocks(id))
    }

    private suspend fun <T> inRedisContext(block: () -> T): T {
        return withContext(Dispatchers.IO) {
            try {
                block()
            } catch (e: RedisException) {
                if (e.message?.contains("OOM", ignoreCase = true) == true) {
                    log.error("Redis command failed because Redis reported OOM", e)
                    throw KhronaRedisOomException("Redis command failed because Redis reported OOM", e)
                }
                log.error("Redis command failed", e)
                throw e
            }
        }
    }

    companion object {
        private val log = LoggerFactory.getLogger(RedisJobStore::class.java)
        private const val CLEANUP_LOCK_TTL_MS = 60_000L
        private const val RELEASE_CLEANUP_LOCK_SCRIPT = """
            if redis.call("get", KEYS[1]) == ARGV[1] then
                return redis.call("del", KEYS[1])
            end
            return 0
        """

        private fun createClient(config: RedisJobStoreConfig): RedisClient {
            val redisUri = RedisURI.create(config.redisUri).apply {
                timeout = config.commandTimeout
            }
            return RedisClient.create(redisUri).also { client ->
                client.setOptions(
                    ClientOptions.builder()
                        .autoReconnect(config.autoReconnect)
                        .requestQueueSize(config.requestQueueSize)
                        .timeoutOptions(TimeoutOptions.enabled(config.commandTimeout))
                        .build()
                )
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

        private const val LIST_ELIGIBLE_SCRIPT = """
            local jsons = {}
            local seen = {}
            local limit = tonumber(ARGV[2])
            local filter_jobs = #ARGV > 2
            local allowed_jobs = {}
            for i = 3, #ARGV do
                allowed_jobs[ARGV[i]] = true
            end
            local function appendFrom(key, expected_status)
                if #jsons >= limit then return end
                local values = redis.call('ZRANGEBYSCORE', key, '-inf', ARGV[1])
                for _, id in ipairs(values) do
                    if not seen[id] and #jsons < limit then
                        seen[id] = true
                        local raw = redis.call('HGET', KEYS[1], id)
                        if not raw then
                            redis.call('ZREM', key, id)
                        else
                            local ok, execution = pcall(cjson.decode, raw)
                            if not ok or type(execution) ~= 'table' then
                                redis.call('ZREM', key, id)
                            else
                                local status = execution['status'] or 'PENDING'
                                if status ~= expected_status then
                                    redis.call('ZREM', key, id)
                                elseif not filter_jobs or allowed_jobs[execution['jobId']] then
                                    table.insert(jsons, raw)
                                end
                            end
                        end
                    end
                end
            end
            appendFrom(KEYS[2], 'PENDING')
            appendFrom(KEYS[3], 'CLAIMED')
            appendFrom(KEYS[4], 'RUNNING')
            return jsons
        """

        private const val REGISTER_JOB_SCRIPT = """
            local current = redis.call('HGET', KEYS[1], ARGV[1])
            if not current then
                current = ''
            end
            if current ~= ARGV[2] then
                return 0
            end
            redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
            return 1
        """

        private const val SEED_INITIAL_EXECUTION_SCRIPT = """
            local id = ARGV[1]
            local job_id = ARGV[2]
            local job_json = redis.call('HGET', KEYS[6], job_id)
            if job_json then
                local ok_job, job = pcall(cjson.decode, job_json)
                if ok_job and type(job) == 'table' and job['tombstoned'] == true then
                    return 0
                end
            end
            if redis.call('HGET', KEYS[5], job_id) == id then
                return 0
            end
            if redis.call('HEXISTS', KEYS[1], id) == 1 then
                redis.call('HSET', KEYS[5], job_id, id)
                return 0
            end
            local function hasJobInSet(skey, mode)
                local ids = redis.call('SMEMBERS', skey)
                for _, existing_id in ipairs(ids) do
                    local raw = redis.call('HGET', KEYS[1], existing_id)
                    if not raw then
                        redis.call('SREM', skey, existing_id)
                    else
                        local ok, exec = pcall(cjson.decode, raw)
                        if not ok or type(exec) ~= 'table' then
                            redis.call('SREM', skey, existing_id)
                        else
                            local status = exec['status'] or 'PENDING'
                            local matches = exec['jobId'] == job_id and (
                                (mode == 'PENDING' and status == 'PENDING') or
                                (mode == 'ACTIVE' and (status == 'CLAIMED' or status == 'RUNNING'))
                            )
                            if matches then
                                return true
                            else
                                redis.call('SREM', skey, existing_id)
                            end
                        end
                    end
                end
                return false
            end
            if hasJobInSet(KEYS[7], 'PENDING') or hasJobInSet(KEYS[8], 'ACTIVE') then
                return 0
            end
            redis.call('HSET', KEYS[5], job_id, id)
            redis.call('HSET', KEYS[1], id, ARGV[3])
            redis.call('ZADD', KEYS[2], tonumber(ARGV[4]), id)
            redis.call('SADD', KEYS[7], id)
            return 1
        """

        private const val SAVE_EXECUTION_SCRIPT = """
            local id = ARGV[1]
            local new_status = ARGV[3]
            local if_absent = ARGV[8] == '1'
            if if_absent and redis.call('HEXISTS', KEYS[1], id) == 1 then
                return 0
            end
            if new_status == 'PENDING' then
                local existing_raw = redis.call('HGET', KEYS[1], id)
                if existing_raw then
                    local ok, existing = pcall(cjson.decode, existing_raw)
                    if ok and type(existing) == 'table' then
                        local existing_status = existing['status'] or 'PENDING'
                        if existing_status ~= 'PENDING' then
                            return 0
                        end
                    end
                end
            end

            redis.call('HSET', KEYS[1], id, ARGV[2])
            redis.call('ZREM', KEYS[2], id)
            redis.call('ZREM', KEYS[3], id)
            redis.call('ZREM', KEYS[4], id)
            redis.call('SREM', KEYS[7], id)
            redis.call('SREM', KEYS[8], id)
            local lock_indexes = redis.call('SMEMBERS', KEYS[5])
            for _, lock_index in ipairs(lock_indexes) do
                redis.call('SREM', lock_index, id)
            end
            redis.call('DEL', KEYS[5])

            if new_status == 'PENDING' then
                redis.call('ZADD', KEYS[2], tonumber(ARGV[4]), id)
                redis.call('SADD', KEYS[7], id)
                redis.call('DEL', KEYS[6])
            elseif new_status == 'CLAIMED' then
                redis.call('SADD', KEYS[8], id)
                if ARGV[5] ~= '' then
                    redis.call('ZADD', KEYS[3], tonumber(ARGV[5]), id)
                    redis.call('PEXPIRE', KEYS[6], tonumber(ARGV[6]))
                end
            elseif new_status == 'RUNNING' then
                redis.call('SADD', KEYS[8], id)
                if ARGV[5] ~= '' then
                    redis.call('ZADD', KEYS[4], tonumber(ARGV[5]), id)
                    redis.call('PEXPIRE', KEYS[6], tonumber(ARGV[6]))
                end
            else
                redis.call('DEL', KEYS[6])
            end

            if (new_status == 'CLAIMED' or new_status == 'RUNNING') and ARGV[7] ~= '' then
                redis.call('SADD', ARGV[7], id)
                redis.call('SADD', KEYS[5], ARGV[7])
            end
            return 1
        """

        private const val IS_LOCK_HELD_SCRIPT = """
            local held = 0
            local now_ms = tonumber(ARGV[2])
            local ids = redis.call('SMEMBERS', KEYS[2])
            for _, id in ipairs(ids) do
                local raw = redis.call('HGET', KEYS[1], id)
                if not raw then
                    redis.call('SREM', KEYS[2], id)
                    redis.call('DEL', ARGV[3] .. id)
                else
                    local ok, execution = pcall(cjson.decode, raw)
                    if not ok or type(execution) ~= 'table' then
                        redis.call('SREM', KEYS[2], id)
                    else
                        local status = execution['status'] or 'PENDING'
                        if status ~= 'CLAIMED' and status ~= 'RUNNING' then
                            redis.call('SREM', KEYS[2], id)
                        else
                            local expires_at = execution['expiresAt']
                            local unexpired = false
                            if expires_at == nil or expires_at == cjson.null then
                                unexpired = true
                            else
                                local zkey = status == 'CLAIMED' and KEYS[3] or KEYS[4]
                                local score = redis.call('ZSCORE', zkey, id)
                                unexpired = score ~= false and tonumber(score) > now_ms
                            end
                            if unexpired and id ~= ARGV[1] then
                                held = 1
                            end
                        end
                    end
                end
            end
            return held
        """

        private const val CLEANUP_BATCH_SCRIPT = """
            local deleted = 0
            local exec_locks_prefix = ARGV[1]
            local claim_lock_prefix = ARGV[2]
            local job_pending_prefix = ARGV[3]
            local job_active_prefix = ARGV[4]
            for i = 5, #ARGV do
                local id = ARGV[i]
                local raw = redis.call('HGET', KEYS[1], id)
                local can_delete = true
                local job_id = nil
                if raw then
                    local ok, execution = pcall(cjson.decode, raw)
                    if not ok or type(execution) ~= 'table' then
                        can_delete = false
                    else
                        job_id = execution['jobId']
                        local status = execution['status'] or 'PENDING'
                        if status == 'PENDING' or status == 'CLAIMED' or status == 'RUNNING' then
                            can_delete = false
                        end
                    end
                end
                if can_delete then
                    deleted = deleted + redis.call('HDEL', KEYS[1], id)
                    redis.call('ZREM', KEYS[2], id)
                    redis.call('ZREM', KEYS[3], id)
                    redis.call('ZREM', KEYS[4], id)
                    if job_id ~= nil and job_id ~= cjson.null then
                        redis.call('SREM', job_pending_prefix .. job_id, id)
                        redis.call('SREM', job_active_prefix .. job_id, id)
                    end
                    local exec_locks_key = exec_locks_prefix .. id
                    local lock_indexes = redis.call('SMEMBERS', exec_locks_key)
                    for _, lock_index in ipairs(lock_indexes) do
                        redis.call('SREM', lock_index, id)
                    end
                    redis.call('DEL', exec_locks_key)
                    redis.call('DEL', claim_lock_prefix .. id)
                end
            end
            return deleted
        """

        private const val LIST_EXPIRED_SCRIPT = """
            local ids = {}
            local seen = {}
            for _, key in ipairs(KEYS) do
                local values = redis.call('ZRANGEBYSCORE', key, '-inf', ARGV[1])
                for _, id in ipairs(values) do
                    if not seen[id] then
                        seen[id] = true
                        table.insert(ids, id)
                    end
                end
            end
            return ids
        """

        private const val HEARTBEAT_EXECUTION_SCRIPT = """
            local id = ARGV[1]
            local execution_json = redis.call('HGET', KEYS[1], id)
            if not execution_json then
                return 0
            end

            local ok_exec, execution = pcall(cjson.decode, execution_json)
            if not ok_exec or type(execution) ~= 'table' then
                return 0
            end
            local status = execution['status'] or 'PENDING'
            if status ~= 'CLAIMED' and status ~= 'RUNNING' then
                return 0
            end
            if execution['workerId'] ~= ARGV[2] then
                return 0
            end

            local active_index = status == 'CLAIMED' and KEYS[2] or KEYS[3]
            local current_expiry = redis.call('ZSCORE', active_index, id)
            local redis_time = redis.call('TIME')
            local redis_now_ms = tonumber(redis_time[1]) * 1000 + math.floor(tonumber(redis_time[2]) / 1000)
            local check_now_ms = math.max(tonumber(ARGV[5]), redis_now_ms)
            if not current_expiry or tonumber(current_expiry) <= check_now_ms then
                return 0
            end

            execution['expiresAt'] = ARGV[3]
            redis.call('HSET', KEYS[1], id, cjson.encode(execution))
            redis.call('ZADD', active_index, ARGV[4], id)
            redis.call('PEXPIRE', KEYS[4], ARGV[6])
            return 1
        """

        private const val CLAIM_EXECUTION_SCRIPT = """
            local id = ARGV[1]
            local execution_json = redis.call('HGET', KEYS[1], id)
            if not execution_json then
                return 0
            end

            local ok_exec, execution = pcall(cjson.decode, execution_json)
            if not ok_exec or type(execution) ~= 'table' then
                return 0
            end
            local job_id = execution['jobId']
            if job_id ~= nil and job_id ~= cjson.null then
                local job_json = redis.call('HGET', KEYS[7], job_id)
                if job_json then
                    local ok, job = pcall(cjson.decode, job_json)
                    if not ok or type(job) ~= 'table' or job['paused'] == true or job['tombstoned'] == true then
                        return 0
                    end
                end
            end
            local status = execution['status'] or 'PENDING'
            local claimable = false

            if status == 'PENDING' then
                claimable = true
            elseif status == 'CLAIMED' or status == 'RUNNING' then
                local redis_time = redis.call('TIME')
                local redis_now_ms = tonumber(redis_time[1]) * 1000 + math.floor(tonumber(redis_time[2]) / 1000)
                local active_index = status == 'CLAIMED' and KEYS[3] or KEYS[4]
                local score = redis.call('ZSCORE', active_index, id)
                claimable = score ~= false and tonumber(score) <= redis_now_ms
            end

            if not claimable then
                return 0
            end

            redis.call('ZREM', KEYS[2], id)
            redis.call('ZREM', KEYS[3], id)
            redis.call('ZREM', KEYS[4], id)
            if job_id ~= nil and job_id ~= cjson.null then
                redis.call('SREM', ARGV[9] .. job_id, id)
                redis.call('SADD', ARGV[10] .. job_id, id)
            end

            local lock_indexes = redis.call('SMEMBERS', KEYS[6])
            for _, lock_index in ipairs(lock_indexes) do
                redis.call('SREM', lock_index, id)
            end
            redis.call('DEL', KEYS[6])

            execution['status'] = 'CLAIMED'
            execution['workerId'] = ARGV[2]
            execution['startedAt'] = ARGV[3]
            execution['expiresAt'] = ARGV[4]
            redis.call('HSET', KEYS[1], id, cjson.encode(execution))
            redis.call('ZADD', KEYS[3], ARGV[6], id)
            redis.call('SET', KEYS[5], ARGV[2], 'PX', ARGV[7])

            local lock_key = execution['lockKey']
            if lock_key ~= nil and lock_key ~= cjson.null then
                local lock_index = ARGV[8] .. lock_key
                redis.call('SADD', lock_index, id)
                redis.call('SADD', KEYS[6], lock_index)
            end

            return 1
        """

        private const val SUPERSEDE_BY_LOCK_SCRIPT = """
            local superseded = {}
            local ids = redis.call('SMEMBERS', KEYS[2])

            for _, id in ipairs(ids) do
                local execution_json = redis.call('HGET', KEYS[1], id)
                if not execution_json then
                    redis.call('SREM', KEYS[2], id)
                elseif id ~= ARGV[1] then
                    local ok_exec, execution = pcall(cjson.decode, execution_json)
                    if ok_exec and type(execution) == 'table' then
                        local status = execution['status'] or 'PENDING'
                        if status == 'CLAIMED' or status == 'RUNNING' then
                            execution['status'] = 'SUPERSEDED'
                            execution['completedAt'] = ARGV[2]
                            local execution_locks_key = ARGV[3] .. id
                            local lock_indexes = redis.call('SMEMBERS', execution_locks_key)
                            for _, lock_index in ipairs(lock_indexes) do
                                redis.call('SREM', lock_index, id)
                            end

                            redis.call('HSET', KEYS[1], id, cjson.encode(execution))
                            redis.call('ZREM', KEYS[3], id)
                            redis.call('ZREM', KEYS[4], id)
                            local job_id = execution['jobId']
                            if job_id ~= nil and job_id ~= cjson.null then
                                redis.call('SREM', ARGV[5] .. job_id, id)
                                redis.call('SREM', ARGV[6] .. job_id, id)
                            end
                            redis.call('DEL', execution_locks_key)
                            redis.call('DEL', ARGV[4] .. id)
                            table.insert(superseded, id)
                        end
                    end
                end
            end

            return superseded
        """

        private const val RESET_EXPIRED_EXECUTION_SCRIPT = """
            local id = ARGV[1]
            local execution_json = redis.call('HGET', KEYS[1], id)
            if not execution_json then
                return 0
            end

            local ok_exec, execution = pcall(cjson.decode, execution_json)
            if not ok_exec or type(execution) ~= 'table' then
                return 0
            end
            local status = execution['status'] or 'PENDING'
            if status ~= 'CLAIMED' and status ~= 'RUNNING' then
                return 0
            end

            local active_index = status == 'CLAIMED' and KEYS[3] or KEYS[4]
            local current_expiry = redis.call('ZSCORE', active_index, id)
            local redis_time = redis.call('TIME')
            local redis_now_ms = tonumber(redis_time[1]) * 1000 + math.floor(tonumber(redis_time[2]) / 1000)
            if not current_expiry or tonumber(current_expiry) > redis_now_ms then
                return 0
            end

            redis.call('ZREM', KEYS[3], id)
            redis.call('ZREM', KEYS[4], id)
            local job_id = execution['jobId']
            if job_id ~= nil and job_id ~= cjson.null then
                redis.call('SREM', ARGV[5] .. job_id, id)
                redis.call('SADD', ARGV[4] .. job_id, id)
            end
            local lock_indexes = redis.call('SMEMBERS', KEYS[5])
            for _, lock_index in ipairs(lock_indexes) do
                redis.call('SREM', lock_index, id)
            end
            redis.call('DEL', KEYS[5])
            redis.call('DEL', KEYS[6])

            execution['status'] = 'PENDING'
            execution['workerId'] = cjson.null
            execution['startedAt'] = cjson.null
            execution['expiresAt'] = cjson.null
            redis.call('HSET', KEYS[1], id, cjson.encode(execution))
            redis.call('ZADD', KEYS[2], ARGV[3], id)
            return 1
        """

        private const val UPDATE_EXECUTION_STATUS_SCRIPT = """
            local id = ARGV[1]
            local execution_json = redis.call('HGET', KEYS[1], id)
            if not execution_json then
                return 0
            end

            local ok_exec, execution = pcall(cjson.decode, execution_json)
            if not ok_exec or type(execution) ~= 'table' then
                return 0
            end
            local current_status = execution['status'] or 'PENDING'
            local current_expiry = redis.call('ZSCORE', KEYS[3], id) or redis.call('ZSCORE', KEYS[4], id)
            if ARGV[9] ~= '' then
                if (current_status ~= 'CLAIMED' and current_status ~= 'RUNNING') or execution['workerId'] ~= ARGV[9] then
                    return 0
                end
                local redis_time = redis.call('TIME')
                local redis_now_ms = tonumber(redis_time[1]) * 1000 + math.floor(tonumber(redis_time[2]) / 1000)
                if not current_expiry or tonumber(current_expiry) <= redis_now_ms then
                    return 0
                end
            end

            redis.call('ZREM', KEYS[2], id)
            redis.call('ZREM', KEYS[3], id)
            redis.call('ZREM', KEYS[4], id)
            local job_id = execution['jobId']
            if job_id ~= nil and job_id ~= cjson.null then
                redis.call('SREM', ARGV[14] .. job_id, id)
                redis.call('SREM', ARGV[15] .. job_id, id)
            end

            local lock_indexes = redis.call('SMEMBERS', KEYS[5])
            for _, lock_index in ipairs(lock_indexes) do
                redis.call('SREM', lock_index, id)
            end
            redis.call('DEL', KEYS[5])

            execution['status'] = ARGV[2]
            if ARGV[3] == '' then
                execution['error'] = cjson.null
            else
                execution['error'] = ARGV[3]
            end
            if ARGV[4] == 'true' and ARGV[5] ~= '' then
                execution['completedAt'] = ARGV[5]
            end
            if ARGV[2] == 'PENDING' then
                execution['workerId'] = cjson.null
                execution['startedAt'] = cjson.null
                execution['expiresAt'] = cjson.null
            end

            redis.call('HSET', KEYS[1], id, cjson.encode(execution))

            local claim_lock_key = ARGV[8] .. id
            if ARGV[2] == 'PENDING' then
                redis.call('ZADD', KEYS[2], ARGV[6], id)
                if job_id ~= nil and job_id ~= cjson.null then
                    redis.call('SADD', ARGV[14] .. job_id, id)
                end
                redis.call('DEL', claim_lock_key)
            elseif ARGV[2] == 'CLAIMED' then
                if job_id ~= nil and job_id ~= cjson.null then
                    redis.call('SADD', ARGV[15] .. job_id, id)
                end
                if current_expiry then
                    redis.call('ZADD', KEYS[3], current_expiry, id)
                end
            elseif ARGV[2] == 'RUNNING' then
                if job_id ~= nil and job_id ~= cjson.null then
                    redis.call('SADD', ARGV[15] .. job_id, id)
                end
                if current_expiry then
                    redis.call('ZADD', KEYS[4], current_expiry, id)
                end
            else
                redis.call('DEL', claim_lock_key)
            end

            local lock_key = execution['lockKey']
            if (ARGV[2] == 'CLAIMED' or ARGV[2] == 'RUNNING') and lock_key ~= nil and lock_key ~= cjson.null then
                local lock_index = ARGV[7] .. lock_key
                redis.call('SADD', lock_index, id)
                redis.call('SADD', KEYS[5], lock_index)
            end

            if ARGV[10] and ARGV[10] ~= '' then
                local next_blocked = false
                local next_job_json = redis.call('HGET', KEYS[6], ARGV[13])
                if next_job_json then
                    local ok_next, next_job = pcall(cjson.decode, next_job_json)
                    if not ok_next or type(next_job) ~= 'table' or next_job['tombstoned'] == true then
                        next_blocked = true
                    end
                end
                if not next_blocked and redis.call('HEXISTS', KEYS[1], ARGV[10]) == 0 then
                    redis.call('HSET', KEYS[1], ARGV[10], ARGV[11])
                    redis.call('ZADD', KEYS[2], tonumber(ARGV[12]), ARGV[10])
                    redis.call('SADD', ARGV[14] .. ARGV[13], ARGV[10])
                end
            end

            return 1
        """

        private const val REPLAY_DEAD_LETTER_SCRIPT = """
            local dead_id = ARGV[1]
            local replay_id = ARGV[2]
            local replay_job_id = ARGV[3]
            local raw = redis.call('HGET', KEYS[1], dead_id)
            if not raw then
                return 0
            end
            local ok_exec, execution = pcall(cjson.decode, raw)
            if not ok_exec or type(execution) ~= 'table' then
                return 0
            end
            local status = execution['status'] or 'PENDING'
            if status ~= 'DEAD_LETTERED' then
                return 0
            end
            if execution['jobId'] ~= replay_job_id then
                return 0
            end
            local job_json = redis.call('HGET', KEYS[3], replay_job_id)
            if job_json then
                local ok_job, job = pcall(cjson.decode, job_json)
                if not ok_job or type(job) ~= 'table' or job['tombstoned'] == true then
                    return 0
                end
            end
            if redis.call('HEXISTS', KEYS[1], replay_id) == 1 then
                return 0
            end
            execution['status'] = 'REPLAYED'
            execution['completedAt'] = ARGV[6]
            if ARGV[8] == '1' then
                execution['error'] = ARGV[7]
            end
            redis.call('HSET', KEYS[1], dead_id, cjson.encode(execution))
            redis.call('HSET', KEYS[1], replay_id, ARGV[4])
            redis.call('ZADD', KEYS[2], tonumber(ARGV[5]), replay_id)
            redis.call('SADD', ARGV[9] .. replay_job_id, replay_id)
            return 1
        """

        private const val CANCEL_PENDING_BY_JOB_SCRIPT = """
            local target_job_id = ARGV[1]
            local completed_at = ARGV[2]
            local error_val = ARGV[3]
            local has_error = ARGV[4]
            local claim_lock_prefix = ARGV[5]
            local cancelled = {}
            local ids = redis.call('SMEMBERS', KEYS[3])
            for _, id in ipairs(ids) do
                local raw = redis.call('HGET', KEYS[1], id)
                if not raw then
                    redis.call('SREM', KEYS[3], id)
                else
                    local ok, execution = pcall(cjson.decode, raw)
                    if not ok or type(execution) ~= 'table' then
                        redis.call('SREM', KEYS[3], id)
                    else
                        local status = execution['status'] or 'PENDING'
                        if execution['jobId'] == target_job_id and status == 'PENDING' then
                            execution['status'] = 'CANCELLED'
                            execution['completedAt'] = completed_at
                            if has_error == '1' then
                                execution['error'] = error_val
                            end
                            redis.call('HSET', KEYS[1], id, cjson.encode(execution))
                            redis.call('ZREM', KEYS[2], id)
                            redis.call('SREM', KEYS[3], id)
                            redis.call('DEL', claim_lock_prefix .. id)
                            table.insert(cancelled, id)
                        else
                            redis.call('SREM', KEYS[3], id)
                        end
                    end
                end
            end
            return cancelled
        """

        private const val DELETE_JOB_SCRIPT = """
            local deleted = redis.call('HDEL', KEYS[1], ARGV[1])
            redis.call('HDEL', KEYS[2], ARGV[1])
            return deleted
        """
    }
}

@Serializable
private data class StoredExecution(
    val id: String,
    val jobId: String,
    val scheduledAt: String,
    val startedAt: String? = null,
    val completedAt: String? = null,
    val expiresAt: String? = null,
    val status: String = ExecutionStatus.PENDING.name,
    val attempt: Int = 0,
    val workerId: String? = null,
    val lockKey: String? = null,
    val error: String? = null,
    val payloadJson: String? = null,
    val correlationId: String? = id
)

private fun JobExecution.toStored(): StoredExecution {
    return StoredExecution(
        id = id.toString(),
        jobId = jobId,
        scheduledAt = scheduledAt.toString(),
        startedAt = startedAt?.toString(),
        completedAt = completedAt?.toString(),
        expiresAt = expiresAt?.toString(),
        status = status.name,
        attempt = attempt,
        workerId = workerId,
        lockKey = lockKey,
        error = error,
        payloadJson = PayloadCodec.encodeToJsonString(payload),
        correlationId = correlationId
    )
}

private fun StoredExecution.toExecution(): JobExecution {
    return JobExecution(
        id = UUID.fromString(id),
        jobId = jobId,
        scheduledAt = Instant.parse(scheduledAt),
        startedAt = startedAt?.let { Instant.parse(it) },
        completedAt = completedAt?.let { Instant.parse(it) },
        expiresAt = expiresAt?.let { Instant.parse(it) },
        status = ExecutionStatus.valueOf(status),
        attempt = attempt,
        workerId = workerId,
        lockKey = lockKey,
        error = error,
        payload = payloadJson?.let { PayloadCodec.decodeFromJsonString(it) },
        correlationId = correlationId
    )
}

private data class RedisKeys(private val namespace: String) {
    val jobs = "$namespace:jobs"
    val executions = "$namespace:executions"
    val seededExecutions = "$namespace:seeded-executions"
    val pending = "$namespace:pending"
    val claimed = "$namespace:claimed"
    val running = "$namespace:running"
    val jobPendingPrefix = "$namespace:job-pending:"
    val jobActivePrefix = "$namespace:job-active:"
    val lockPrefix = "$namespace:locks:"
    val executionLocksPrefix = "$namespace:execution-locks:"
    val claimLockPrefix = "$namespace:claim-locks:"
    val cleanupLock = "$namespace:cleanup:lock"

    fun jobPending(jobId: String) = "$jobPendingPrefix$jobId"
    fun jobActive(jobId: String) = "$jobActivePrefix$jobId"
    fun lock(lockKey: String) = "$lockPrefix$lockKey"
    fun executionLocks(id: String) = "$executionLocksPrefix$id"
    fun claimLock(id: String) = "$claimLockPrefix$id"
}

private fun Instant.toScore(): String = toEpochMilli().toString()
private fun String.toScore(): Double = Instant.parse(this).toEpochMilli().toDouble()
private fun Duration.toRedisTtlMillis(): Long = toMillis().coerceAtLeast(1)
private fun Instant.ttlFromNowMillis(): Long = Duration.between(Instant.now(), this).toRedisTtlMillis()
