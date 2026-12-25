package io.khrona.core

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant

class IntervalTriggerTest {

    @Test
    fun `should calculate next execution time correctly`() {
        val trigger = IntervalTrigger(Duration.ofMinutes(10))
        val now = Instant.parse("2026-04-23T10:00:00Z")
        
        val next = trigger.nextExecutionTime(now)
        
        assertEquals(Instant.parse("2026-04-23T10:10:00Z"), next)
    }

    @Test
    fun `should reject zero and negative interval`() {
        assertThrows(IllegalArgumentException::class.java) {
            IntervalTrigger(Duration.ZERO)
        }
        assertThrows(IllegalArgumentException::class.java) {
            IntervalTrigger(Duration.ofMillis(-100))
        }
    }

    @Test
    fun `should reject negative initialDelay and allow zero`() {
        assertThrows(IllegalArgumentException::class.java) {
            IntervalTrigger(Duration.ofSeconds(1), Duration.ofMillis(-1))
        }
        val trigger = IntervalTrigger(Duration.ofSeconds(1), Duration.ZERO)
        assertEquals(Duration.ZERO, trigger.initialDelay)
    }
}
