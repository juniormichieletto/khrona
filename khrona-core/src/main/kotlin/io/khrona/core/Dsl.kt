package io.khrona.core

import java.time.Duration
import java.time.ZoneId
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.hours
import kotlin.time.toJavaDuration
import kotlin.time.toKotlinDuration

class JobBuilder(val id: String) {
    var description: String? = null
    var trigger: Trigger? = null
    private var handler: JobHandler? = null
    var retryPolicy: RetryPolicy = RetryPolicy.DEFAULT
    var concurrencyPolicy: ConcurrencyPolicy = ConcurrencyPolicy.FORBID
    var misfirePolicy: MisfirePolicy = MisfirePolicy.FIRE_NOW
    var lockKey: String? = null
    var timeout: Duration? = null
    var paused: Boolean = false

    fun timeout(duration: kotlin.time.Duration) {
        this.timeout = duration.toJavaDuration()
    }

    fun timeout(duration: java.time.Duration) {
        this.timeout = duration
    }

    fun retry(block: RetryPolicyBuilder.() -> Unit) {
        val builder = RetryPolicyBuilder()
        builder.block()
        this.retryPolicy = builder.build()
    }

    fun every(interval: java.time.Duration) {
        if (this.trigger != null) throw IllegalStateException("Trigger already defined for job $id")
        this.trigger = IntervalTrigger(interval)
    }

    /**
     * Extension to support kotlin.time.Duration in the DSL
     */
    fun every(interval: kotlin.time.Duration) {
        every(java.time.Duration.ofMillis(interval.inWholeMilliseconds))
    }

    /**
     * Schedules the job to run once as soon as the scheduler starts.
     */
    fun once() {
        if (this.trigger != null) throw IllegalStateException("Trigger already defined for job $id")
        this.trigger = OneTimeTrigger(java.time.Instant.EPOCH)
    }

    /**
     * Schedules the job to run once at the specified [time].
     */
    fun at(time: java.time.Instant) {
        if (this.trigger != null) throw IllegalStateException("Trigger already defined for job $id")
        this.trigger = OneTimeTrigger(time)
    }

    /**
     * Defines a cron trigger using Unix format (5 fields: min, hour, dom, month, dow).
     *
     * Example for every minute: "* * * * *"
     */
    fun cron(expression: String) {
        if (this.trigger != null) throw IllegalStateException("Trigger already defined for job $id")
        this.trigger = CronTrigger(expression, id)
    }

    /**
     * Defines a cron trigger evaluated in the provided [zoneId].
     */
    fun cron(expression: String, zoneId: ZoneId) {
        cron(expression, zoneId.id)
    }

    /**
     * Defines a cron trigger evaluated in the provided IANA timezone ID.
     */
    fun cron(expression: String, timeZone: String) {
        if (this.trigger != null) throw IllegalStateException("Trigger already defined for job $id")
        this.trigger = CronTrigger(expression, id, timeZone)
    }

    fun execute(block: JobHandler) {
        this.handler = block
    }

    fun build(): JobDefinition {
        val finalLockKey = lockKey ?: if (concurrencyPolicy != ConcurrencyPolicy.ALLOW) id else null
        return JobDefinition(
            id = id,
            description = description,
            handler = handler ?: throw IllegalArgumentException("Handler must be defined for job $id"),
            trigger = trigger ?: throw IllegalArgumentException("Trigger must be defined for job $id"),
            retryPolicy = retryPolicy,
            concurrencyPolicy = concurrencyPolicy,
            misfirePolicy = misfirePolicy,
            lockKey = finalLockKey,
            timeout = timeout,
            paused = paused
        )
    }
}

class RetryPolicyBuilder {
    var maxAttempts: Int = 3
    var initialDelay: java.time.Duration = java.time.Duration.ofSeconds(1)
    var maxDelay: java.time.Duration = java.time.Duration.ofMinutes(5)
    var factor: Double = 2.0
    var jitter: Double = 0.1

    fun initialDelay(delay: kotlin.time.Duration) {
        this.initialDelay = java.time.Duration.ofMillis(delay.inWholeMilliseconds)
    }

    fun initialDelay(delay: java.time.Duration) {
        this.initialDelay = delay
    }

    fun maxDelay(delay: kotlin.time.Duration) {
        this.maxDelay = java.time.Duration.ofMillis(delay.inWholeMilliseconds)
    }

    fun maxDelay(delay: java.time.Duration) {
        this.maxDelay = delay
    }

    fun build(): RetryPolicy {
        return RetryPolicy(
            maxAttempts = maxAttempts,
            initialDelay = initialDelay,
            maxDelay = maxDelay,
            factor = factor,
            jitter = jitter
        )
    }
}

class KhronaConfig {
    @Volatile
    var store: JobStore? = null
    @Volatile
    var pollingInterval: java.time.Duration = java.time.Duration.ofMillis(1000)
    @Volatile
    var misfireThreshold: java.time.Duration = java.time.Duration.ofSeconds(60)
    @Volatile
    var shutdownTimeout: java.time.Duration = java.time.Duration.ofSeconds(25)
    @Volatile
    var executionLeaseDuration: java.time.Duration = java.time.Duration.ofMinutes(5)
    @Volatile
    var heartbeatInterval: java.time.Duration? = null
    @Volatile
    var pollBatchSize: Int = 100
    @Volatile
    var maxConcurrentExecutions: Int = 100
    @Volatile
    var observer: KhronaObserver = KhronaObserver.NO_OP
    @Volatile
    var errorFormatter: ErrorDiagnosticFormatter = ErrorDiagnosticFormatter.DEFAULT
    @Volatile
    var healthPollFailureThreshold: Int = 2
    @Volatile
    var deadLetterSamplingInterval: java.time.Duration = java.time.Duration.ofMinutes(1)
    val jobs = mutableListOf<JobDefinition>()

    fun pollingInterval(interval: kotlin.time.Duration) {
        this.pollingInterval = java.time.Duration.ofMillis(interval.inWholeMilliseconds)
    }

    fun misfireThreshold(interval: kotlin.time.Duration) {
        this.misfireThreshold = java.time.Duration.ofMillis(interval.inWholeMilliseconds)
    }

    fun shutdownTimeout(timeout: kotlin.time.Duration) {
        this.shutdownTimeout = java.time.Duration.ofMillis(timeout.inWholeMilliseconds)
    }

    fun executionLeaseDuration(duration: kotlin.time.Duration) {
        this.executionLeaseDuration = java.time.Duration.ofMillis(duration.inWholeMilliseconds)
    }

    fun heartbeatInterval(interval: kotlin.time.Duration) {
        this.heartbeatInterval = java.time.Duration.ofMillis(interval.inWholeMilliseconds)
    }

    fun deadLetterSamplingInterval(interval: kotlin.time.Duration) {
        this.deadLetterSamplingInterval = java.time.Duration.ofMillis(interval.inWholeMilliseconds)
    }

    fun addObserver(observer: KhronaObserver) {
        if (observer === KhronaObserver.NO_OP) return
        val current = this.observer
        this.observer = when {
            current === KhronaObserver.NO_OP -> observer
            current is CompositeKhronaObserver -> CompositeKhronaObserver(current.observers + observer)
            else -> CompositeKhronaObserver(listOf(current, observer))
        }
    }

    fun job(id: String, block: JobBuilder.() -> Unit) {
        val builder = JobBuilder(id)
        builder.block()
        jobs.add(builder.build())
    }

    val retentionPolicy = RetentionPolicy()

    fun retention(block: RetentionPolicy.() -> Unit) {
        retentionPolicy.block()
    }

    fun validate() {
        if (pollingInterval.isNegative || pollingInterval.isZero) {
            throw IllegalArgumentException("pollingInterval must be positive")
        }
        if (misfireThreshold.isNegative) {
            throw IllegalArgumentException("misfireThreshold must not be negative")
        }
        if (shutdownTimeout.isNegative) {
            throw IllegalArgumentException("shutdownTimeout must not be negative")
        }
        val effectiveHeartbeat = heartbeatInterval ?: executionLeaseDuration.dividedBy(2)
        if (executionLeaseDuration.isNegative || executionLeaseDuration.isZero) {
            throw IllegalArgumentException("executionLeaseDuration must be positive")
        }
        if (effectiveHeartbeat.isNegative || effectiveHeartbeat.isZero) {
            throw IllegalArgumentException("heartbeatInterval must be positive")
        }
        if (effectiveHeartbeat >= executionLeaseDuration) {
            throw IllegalArgumentException("heartbeatInterval must be strictly less than executionLeaseDuration")
        }
        if (pollBatchSize <= 0) {
            throw IllegalArgumentException("pollBatchSize must be positive")
        }
        if (maxConcurrentExecutions <= 0) {
            throw IllegalArgumentException("maxConcurrentExecutions must be positive")
        }
        if (healthPollFailureThreshold <= 0) {
            throw IllegalArgumentException("healthPollFailureThreshold must be positive")
        }
        if (deadLetterSamplingInterval.isNegative || deadLetterSamplingInterval.isZero) {
            throw IllegalArgumentException("deadLetterSamplingInterval must be positive")
        }
        if (retentionPolicy.enabled) {
            if (!retentionPolicy.maxAge.isPositive()) {
                throw IllegalArgumentException("retentionPolicy.maxAge must be positive")
            }
            if (!retentionPolicy.cleanupInterval.isPositive()) {
                throw IllegalArgumentException("retentionPolicy.cleanupInterval must be positive")
            }
            if (retentionPolicy.batchSize <= 0) {
                throw IllegalArgumentException("retentionPolicy.batchSize must be positive")
            }
            if (retentionPolicy.cleanupJitter !in 0.0..1.0) {
                throw IllegalArgumentException("retentionPolicy.cleanupJitter must be between 0.0 and 1.0")
            }
        }
    }
}

class RetentionPolicy {
    @Volatile
    var enabled: Boolean = true
    @Volatile
    var maxAge: kotlin.time.Duration = 14.days
    @Volatile
    var cleanupInterval: kotlin.time.Duration = 1.hours
    @Volatile
    var cleanupJitter: Double = 0.1
    @Volatile
    var batchSize: Int = 1000
    @Volatile
    var statuses: Set<ExecutionStatus> = setOf(
        ExecutionStatus.SUCCESS,
        ExecutionStatus.FAILED,
        ExecutionStatus.MISFIRED,
        ExecutionStatus.SUPERSEDED,
        ExecutionStatus.CANCELLED
    )

    fun maxAge(duration: kotlin.time.Duration) {
        this.maxAge = duration
    }

    fun maxAge(duration: java.time.Duration) {
        this.maxAge = duration.toKotlinDuration()
    }

    fun cleanupInterval(interval: kotlin.time.Duration) {
        this.cleanupInterval = interval
    }

    fun cleanupInterval(interval: java.time.Duration) {
        this.cleanupInterval = interval.toKotlinDuration()
    }
}

fun Khrona(block: KhronaConfig.() -> Unit): KhronaConfig {
    val config = KhronaConfig()
    config.block()
    return config
}
