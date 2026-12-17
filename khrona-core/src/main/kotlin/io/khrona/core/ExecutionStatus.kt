package io.khrona.core

import kotlinx.serialization.Serializable

@Serializable
enum class ExecutionStatus {
    PENDING,
    CLAIMED,
    RUNNING,
    SUCCESS,
    FAILED,
    DEAD_LETTERED,
    MISFIRED,
    SUPERSEDED,
    CANCELLED,
    REPLAYED;

    val isTerminal: Boolean
        get() = when (this) {
            SUCCESS,
            FAILED,
            DEAD_LETTERED,
            MISFIRED,
            SUPERSEDED,
            CANCELLED,
            REPLAYED -> true
            PENDING,
            CLAIMED,
            RUNNING -> false
        }
}
