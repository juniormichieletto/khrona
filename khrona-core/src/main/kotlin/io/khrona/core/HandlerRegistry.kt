package io.khrona.core

import java.util.concurrent.ConcurrentHashMap

internal class HandlerRegistry {
    private val handlers = ConcurrentHashMap<String, JobHandler>()

    fun register(jobId: String, handler: JobHandler) {
        handlers[jobId] = handler
    }

    fun get(jobId: String): JobHandler? {
        return handlers[jobId]
    }

    fun hasHandler(jobId: String): Boolean {
        return handlers.containsKey(jobId)
    }

    fun remove(jobId: String) {
        handlers.remove(jobId)
    }

    fun registeredJobIds(): Set<String> {
        return handlers.keys.toSet()
    }
}
