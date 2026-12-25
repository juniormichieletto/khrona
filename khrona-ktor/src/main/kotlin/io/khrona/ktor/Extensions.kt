package io.khrona.ktor

import io.khrona.core.CronTrigger
import io.khrona.core.IntervalTrigger
import io.khrona.core.JobDefinition
import io.khrona.core.KhronaConfig
import io.ktor.server.application.*
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.time.Duration
import java.time.Instant
import java.util.Collections
import java.util.WeakHashMap

private val configUpdateMutexes = Collections.synchronizedMap(WeakHashMap<KhronaPlugin, Mutex>())

private fun KhronaPlugin.configMutex(): Mutex =
    synchronized(configUpdateMutexes) {
        configUpdateMutexes.getOrPut(this) { Mutex() }
    }

private fun snapshotConfig(source: KhronaConfig): KhronaConfig = KhronaConfig().apply {
    copySettingsFrom(source)
}

private fun KhronaConfig.copySettingsFrom(source: KhronaConfig) {
    store = source.store
    pollingInterval = source.pollingInterval
    misfireThreshold = source.misfireThreshold
    shutdownTimeout = source.shutdownTimeout
    executionLeaseDuration = source.executionLeaseDuration
    heartbeatInterval = source.heartbeatInterval
    pollBatchSize = source.pollBatchSize
    maxConcurrentExecutions = source.maxConcurrentExecutions
    observer = source.observer
    errorFormatter = source.errorFormatter
    healthPollFailureThreshold = source.healthPollFailureThreshold
    deadLetterSamplingInterval = source.deadLetterSamplingInterval
    retentionPolicy.enabled = source.retentionPolicy.enabled
    retentionPolicy.maxAge = source.retentionPolicy.maxAge
    retentionPolicy.cleanupInterval = source.retentionPolicy.cleanupInterval
    retentionPolicy.cleanupJitter = source.retentionPolicy.cleanupJitter
    retentionPolicy.batchSize = source.retentionPolicy.batchSize
    retentionPolicy.statuses = source.retentionPolicy.statuses
}

private fun validateCandidateJobs(candidate: KhronaConfig, jobs: List<JobDefinition>) {
    val now = Instant.now()
    jobs.forEach { jobDef ->
        when (val trigger = jobDef.trigger) {
            is IntervalTrigger -> {
                if (trigger.interval < candidate.pollingInterval) {
                    throw IllegalArgumentException(
                        "Job ${jobDef.id} has a trigger interval (${trigger.interval}) smaller than the scheduler polling interval (${candidate.pollingInterval})"
                    )
                }
            }
            is CronTrigger -> {
                val next = trigger.nextExecutionTime(now)
                val following = next?.let { trigger.nextExecutionTime(it.plusMillis(1)) }
                if (next != null && following != null) {
                    val gap = Duration.between(next, following)
                    if (gap < candidate.pollingInterval) {
                        throw IllegalArgumentException(
                            "Job ${jobDef.id} has a cron frequency ($gap) smaller than the scheduler polling interval (${candidate.pollingInterval})"
                        )
                    }
                }
            }
            else -> Unit
        }
    }
}

fun Application.installKhrona(configure: KhronaConfig.() -> Unit) {
    install(KhronaPlugin, configure)
}

suspend fun Application.scheduler(block: KhronaConfig.() -> Unit) {
    val plugin = pluginOrNull(KhronaPlugin) ?: throw IllegalStateException("Khrona plugin not installed")
    plugin.configMutex().withLock {
        val currentConfig = plugin.scheduler.config
        val previous = snapshotConfig(currentConfig)
        val previousJobs = currentConfig.jobs.toList()
        val candidate = snapshotConfig(currentConfig)

        candidate.block()
        candidate.validate()
        validateCandidateJobs(candidate, candidate.jobs)

        currentConfig.copySettingsFrom(candidate)
        try {
            candidate.jobs.forEach { job ->
                plugin.scheduler.registerJob(job)
                currentConfig.jobs.removeAll { it.id == job.id }
                currentConfig.jobs.add(job)
            }
        } catch (t: Throwable) {
            currentConfig.copySettingsFrom(previous)
            currentConfig.jobs.clear()
            currentConfig.jobs.addAll(previousJobs)
            throw t
        }
    }
}
