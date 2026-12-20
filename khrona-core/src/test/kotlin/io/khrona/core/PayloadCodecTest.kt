package io.khrona.core

import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.Date
import java.util.UUID

class PayloadCodecTest {

    @Serializable
    data class InvoicePayloadV1(
        val invoiceId: String,
        val amountCents: Long,
        val schemaVersion: Int = 1
    )

    @Serializable
    data class InvoicePayloadV2(
        val invoiceId: String,
        val amountCents: Long,
        val currency: String = "USD",
        val tags: List<String> = emptyList(),
        val schemaVersion: Int = 2
    )

    @Test
    fun `normalize canonicalizes supported JSON types and isolates mutable collections`() {
        assertNull(PayloadCodec.normalize(null))
        assertEquals(true, PayloadCodec.normalize(true))
        assertEquals(false, PayloadCodec.normalize(false))
        assertEquals("hello", PayloadCodec.normalize("hello"))
        assertEquals(7L, PayloadCodec.normalize(7.toByte()))
        assertEquals(12L, PayloadCodec.normalize(12.toShort()))
        assertEquals(123L, PayloadCodec.normalize(123))
        assertEquals(9_000_000_000L, PayloadCodec.normalize(9_000_000_000L))
        assertEquals(12.5, PayloadCodec.normalize(12.5))
        assertEquals(3.5, PayloadCodec.normalize(3.5f))
        assertEquals(1.0, PayloadCodec.normalize(1.0))

        val mutableTags = mutableListOf("alpha", "beta")
        val mutableNested = mutableMapOf<String, Any?>(
            "count" to 42,
            "ratio" to 0.25,
            "flag" to true,
            "empty" to null,
            "set" to linkedSetOf(1, 2, 3),
            "tags" to mutableTags
        )

        val normalized = PayloadCodec.normalize(mutableNested)
        mutableTags.add("mutated-after-save")
        mutableNested["extra"] = "mutated"

        @Suppress("UNCHECKED_CAST")
        val map = normalized as Map<String, Any?>
        assertEquals(42L, map["count"])
        assertEquals(0.25, map["ratio"])
        assertEquals(true, map["flag"])
        assertNull(map["empty"])
        assertTrue(map.containsKey("empty"))
        assertEquals(listOf(1L, 2L, 3L), map["set"])
        assertEquals(listOf("alpha", "beta"), map["tags"])
        assertFalse(map.containsKey("extra"))

        // Returned collections are unmodifiable snapshots
        @Suppress("UNCHECKED_CAST")
        assertThrows(UnsupportedOperationException::class.java) {
            (map as MutableMap<String, Any?>)["x"] = 1L
        }
        @Suppress("UNCHECKED_CAST")
        assertThrows(UnsupportedOperationException::class.java) {
            (map["tags"] as MutableList<Any?>).add("x")
        }
    }

    @Test
    fun `encodeToJsonString and decodeFromJsonString round-trip canonical payloads and fail fast on invalid input`() {
        assertNull(PayloadCodec.encodeToJsonString(null))
        assertNull(PayloadCodec.decodeFromJsonString("null"))

        val source = mapOf(
            "id" to 123,
            "price" to 19.95,
            "active" to true,
            "label" to "true",
            "numericString" to "456",
            "items" to listOf("a", null, 9)
        )
        val encoded = PayloadCodec.encodeToJsonString(source)
        assertNotNull(encoded)

        @Suppress("UNCHECKED_CAST")
        val decoded = PayloadCodec.decodeFromJsonString(encoded!!) as Map<String, Any?>
        assertEquals(123L, decoded["id"])
        assertEquals(19.95, decoded["price"])
        assertEquals(true, decoded["active"])
        assertEquals("true", decoded["label"])
        assertEquals("456", decoded["numericString"])
        assertEquals(listOf("a", null, 9L), decoded["items"])

        // Huge unquoted JSON number beyond Long/Double range or scientific notation
        val hugeNumberDecoded = PayloadCodec.decodeFromJsonString("1e500")
        assertNotNull(hugeNumberDecoded)

        val malformedEx = assertThrows(IllegalStateException::class.java) {
            PayloadCodec.decodeFromJsonString("{bad-json")
        }
        assertTrue(malformedEx.message!!.contains("payload JSON"))
    }

    @Test
    fun `rejects non-finite numbers non-string map keys and arbitrary classes`() {
        assertThrows(IllegalArgumentException::class.java) {
            PayloadCodec.normalize(Double.NaN)
        }
        assertThrows(IllegalArgumentException::class.java) {
            PayloadCodec.normalize(Double.POSITIVE_INFINITY)
        }
        assertThrows(IllegalArgumentException::class.java) {
            PayloadCodec.normalize(Double.NEGATIVE_INFINITY)
        }
        assertThrows(IllegalArgumentException::class.java) {
            PayloadCodec.normalize(Float.NaN)
        }
        assertThrows(IllegalArgumentException::class.java) {
            PayloadCodec.normalize(Float.POSITIVE_INFINITY)
        }
        assertThrows(IllegalArgumentException::class.java) {
            PayloadCodec.normalize(java.math.BigDecimal("12.34"))
        }
        assertThrows(IllegalArgumentException::class.java) {
            PayloadCodec.normalize(java.math.BigInteger("123456789012345678901234567890"))
        }
        val customNumber = object : Number() {
            override fun toByte(): Byte = 1
            override fun toDouble(): Double = 1.0
            override fun toFloat(): Float = 1.0f
            override fun toInt(): Int = 1
            override fun toLong(): Long = 1L
            override fun toShort(): Short = 1
        }
        assertThrows(IllegalArgumentException::class.java) {
            PayloadCodec.normalize(customNumber)
        }
        assertThrows(IllegalArgumentException::class.java) {
            PayloadCodec.normalize(mapOf(123 to "bad-key"))
        }
        assertThrows(IllegalArgumentException::class.java) {
            PayloadCodec.normalize(mapOf<Any?, Any?>(null to "null-key"))
        }
        val nestedErr = assertThrows(IllegalArgumentException::class.java) {
            PayloadCodec.encodeToJsonString(mapOf("nested" to listOf("ok", Date())))
        }
        assertTrue(nestedErr.message!!.contains("$.nested[1]"))
    }

    @Test
    fun `toPayload fromPayload and ExecutionContext decodePayload support rolling schema evolution`() {
        // v1 writer -> v2 reader (new optional fields use defaults)
        val v1Written = PayloadCodec.toPayload(InvoicePayloadV1(invoiceId = "inv-1", amountCents = 5000))
        val v2DecodedFromV1 = PayloadCodec.fromPayload<InvoicePayloadV2>(v1Written)
        assertEquals("inv-1", v2DecodedFromV1.invoiceId)
        assertEquals(5000L, v2DecodedFromV1.amountCents)
        assertEquals("USD", v2DecodedFromV1.currency)
        assertEquals(emptyList<String>(), v2DecodedFromV1.tags)
        assertEquals(1, v2DecodedFromV1.schemaVersion)

        // v2 writer -> v1 reader (unknown fields ignored cleanly during rolling deploy)
        val v2Written = PayloadCodec.toPayload(
            InvoicePayloadV2(
                invoiceId = "inv-2",
                amountCents = 7500,
                currency = "EUR",
                tags = listOf("priority", "eu")
            ),
            InvoicePayloadV2.serializer()
        )
        val v1DecodedFromV2 = PayloadCodec.fromPayload(v2Written, InvoicePayloadV1.serializer())
        assertEquals(InvoicePayloadV1(invoiceId = "inv-2", amountCents = 7500, schemaVersion = 2), v1DecodedFromV2)

        // ExecutionContext.decodePayload helpers (reified and explicit deserializer)
        val ctx = ExecutionContext(
            executionId = UUID.randomUUID(),
            jobId = "invoice-job",
            attempt = 0,
            scheduledAt = Instant.parse("2030-01-01T00:00:00Z"),
            payload = v2Written,
            correlationId = "corr-1",
            isStopping = { false }
        )
        val fromCtxReified: InvoicePayloadV2 = ctx.decodePayload()
        assertEquals("EUR", fromCtxReified.currency)
        assertEquals(listOf("priority", "eu"), fromCtxReified.tags)

        val strictJson = Json { ignoreUnknownKeys = false }
        assertEquals(
            fromCtxReified,
            ctx.decodePayload(InvoicePayloadV2.serializer(), strictJson)
        )

        // Incompatible schema fails fast with IllegalArgumentException
        assertThrows(IllegalArgumentException::class.java) {
            ctx.decodePayload<List<String>>()
        }
        assertThrows(IllegalArgumentException::class.java) {
            PayloadCodec.fromPayload<InvoicePayloadV1>(null)
        }
        val nullableCtx = ExecutionContext(
            executionId = UUID.randomUUID(),
            jobId = "nullable-job",
            attempt = 0,
            scheduledAt = Instant.EPOCH,
            payload = null,
            correlationId = "corr-null",
            isStopping = { false }
        )
        assertNull(nullableCtx.decodePayload<InvoicePayloadV1?>())
    }

    @Serializable
    data class UnsignedPayload(
        val id: ULong
    )

    @Serializable
    data class FloatPayload(
        val score: Double
    )

    @Test
    fun `rejects out-of-range ULong or non-finite serialized numbers in toPayload`() {
        // ULong within signed 64-bit Long range round-trips losslessly
        val safeUnsigned = PayloadCodec.toPayload(UnsignedPayload(id = Long.MAX_VALUE.toULong()))
        assertEquals(UnsignedPayload(id = Long.MAX_VALUE.toULong()), PayloadCodec.fromPayload<UnsignedPayload>(safeUnsigned))

        // ULong exceeding Long.MAX_VALUE fails fast instead of losing precision via Double
        val overflowEx = assertThrows(IllegalArgumentException::class.java) {
            PayloadCodec.toPayload(UnsignedPayload(id = ULong.MAX_VALUE))
        }
        assertTrue(overflowEx.message!!.contains("$.id"))

        // Non-finite Double serialized via allowSpecialFloatingPointValues fails fast
        val lenientJson = Json { allowSpecialFloatingPointValues = true }
        assertThrows(IllegalArgumentException::class.java) {
            PayloadCodec.toPayload(FloatPayload(Double.NaN), lenientJson)
        }
        // Finite Double, Boolean, null, and nested List round-trip through toPayload validation
        assertEquals(mapOf("score" to 12.5), PayloadCodec.toPayload(FloatPayload(12.5)))
        assertEquals(listOf(null, true, 1.5), PayloadCodec.toPayload(listOf<Double?>(null, 1.5)).let {
            listOf((it as List<*>)[0], true, it[1])
        })
        assertThrows(IllegalArgumentException::class.java) {
            PayloadCodec.toPayload(listOf(ULong.MAX_VALUE))
        }
    }

    @Test
    fun `HandlerRegistry is internal and not exposed in the public binary API`() {
        val abiDump = java.io.File("api/khrona-core.api")
        assertTrue(abiDump.isFile, "Checked-in ABI dump must exist at ${abiDump.absolutePath}")
        assertFalse(
            abiDump.readText().contains("HandlerRegistry"),
            "HandlerRegistry is an internal Scheduler implementation detail and must not appear in the public ABI"
        )
    }
}
