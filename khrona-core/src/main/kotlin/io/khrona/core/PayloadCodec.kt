package io.khrona.core

import kotlinx.serialization.DeserializationStrategy
import kotlinx.serialization.SerializationException
import kotlinx.serialization.SerializationStrategy
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.doubleOrNull
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.serializer
import java.util.Collections

/**
 * Portable JSON-compatible payload codec shared across `MemoryJobStore`, `JdbcJobStore`, and `RedisJobStore`.
 *
 * Khrona execution payloads follow a deterministic JSON value model:
 * - `null` -> `null`
 * - [Boolean] -> [Boolean]
 * - [String] -> [String]
 * - Finite integral [Number] (`Byte`, `Short`, `Int`, `Long`) -> [Long]
 * - Finite floating-point [Number] (`Float`, `Double`) -> [Double]
 * - [Iterable] -> unmodifiable `List<Any?>`
 * - [Map] with [String] keys -> unmodifiable `Map<String, Any?>`
 *
 * Non-finite numbers (`NaN`, `Infinity`), non-[String] map keys, and arbitrary runtime objects
 * fail fast with [IllegalArgumentException] across all built-in stores. For strongly typed
 * payloads and rolling-upgrade schema evolution, use [toPayload], [fromPayload], or
 * [ExecutionContext.decodePayload] with `@Serializable` data classes.
 */
object PayloadCodec {

    /**
     * Default [Json] configuration for typed `@Serializable` payload conversion:
     * `ignoreUnknownKeys = true` (old nodes tolerate newly added fields during rolling deploys)
     * and `encodeDefaults = true` (explicitly persists default values for cross-version clarity).
     */
    val DEFAULT_JSON: Json = Json {
        ignoreUnknownKeys = true
        encodeDefaults = true
    }

    /**
     * Validates [payload] against Khrona's portable JSON value model and returns its canonical,
     * deeply unmodifiable runtime representation.
     *
     * @throws IllegalArgumentException if [payload] contains non-finite numbers, non-[String] map keys,
     * or unsupported object types.
     */
    fun normalize(payload: Any?): Any? {
        if (payload == null) return null
        return toJsonElement(payload, "$").toCanonicalValue()
    }

    /**
     * Validates and encodes [payload] to a JSON string, returning `null` when [payload] is `null`.
     *
     * @throws IllegalArgumentException if [payload] violates the portable JSON value model.
     */
    fun encodeToJsonString(payload: Any?): String? {
        if (payload == null) return null
        return DEFAULT_JSON.encodeToString(JsonElement.serializer(), toJsonElement(payload, "$"))
    }

    /**
     * Decodes a persisted [payloadJson] string into its canonical runtime representation.
     *
     * @throws IllegalStateException if [payloadJson] is malformed JSON.
     */
    fun decodeFromJsonString(payloadJson: String): Any? {
        val element = try {
            DEFAULT_JSON.parseToJsonElement(payloadJson)
        } catch (e: Exception) {
            throw IllegalStateException("Failed to parse persisted payload JSON", e)
        }
        return element.toCanonicalValue()
    }

    /**
     * Converts a `@Serializable` [value] into Khrona's canonical JSON-compatible payload representation
     * using [serializer] and [json].
     *
     * @throws IllegalArgumentException if the serialized JSON contains integers outside signed 64-bit
     * [Long] range (e.g. `ULong > Long.MAX_VALUE`) or non-finite floating-point values.
     */
    fun <T> toPayload(
        value: T,
        serializer: SerializationStrategy<T>,
        json: Json = DEFAULT_JSON
    ): Any? = json.encodeToJsonElement(serializer, value).toValidatedCanonicalValue("$")

    /**
     * Converts a `@Serializable` [value] into Khrona's canonical JSON-compatible payload representation.
     */
    inline fun <reified T> toPayload(
        value: T,
        json: Json = DEFAULT_JSON
    ): Any? = toPayload(value, serializer<T>(), json)

    /**
     * Decodes a canonical or JSON-compatible [payload] into `@Serializable` type [T]
     * using [deserializer] and [json].
     *
     * @throws IllegalArgumentException if [payload] is incompatible with [T] or contains unsupported types.
     */
    fun <T> fromPayload(
        payload: Any?,
        deserializer: DeserializationStrategy<T>,
        json: Json = DEFAULT_JSON
    ): T {
        val element = toJsonElement(payload, "$")
        return try {
            json.decodeFromJsonElement(deserializer, element)
        } catch (e: SerializationException) {
            throw IllegalArgumentException(
                "Failed to decode payload as ${deserializer.descriptor.serialName}: ${e.message}",
                e
            )
        }
    }

    /**
     * Decodes a canonical or JSON-compatible [payload] into `@Serializable` type [T].
     */
    inline fun <reified T> fromPayload(
        payload: Any?,
        json: Json = DEFAULT_JSON
    ): T = fromPayload(payload, serializer<T>(), json)

    private fun toJsonElement(value: Any?, path: String): JsonElement {
        return when (value) {
            null -> JsonNull
            is Boolean -> JsonPrimitive(value)
            is String -> JsonPrimitive(value)
            is Byte -> JsonPrimitive(value.toLong())
            is Short -> JsonPrimitive(value.toLong())
            is Int -> JsonPrimitive(value.toLong())
            is Long -> JsonPrimitive(value)
            is Float -> {
                if (!value.isFinite()) {
                    throw IllegalArgumentException("Unsupported numeric value at $path: $value")
                }
                JsonPrimitive(value.toDouble())
            }
            is Double -> {
                if (!value.isFinite()) {
                    throw IllegalArgumentException("Unsupported numeric value at $path: $value")
                }
                JsonPrimitive(value)
            }
            is Map<*, *> -> {
                val mapped = LinkedHashMap<String, JsonElement>(value.size)
                for ((rawKey, rawVal) in value) {
                    val key = rawKey as? String
                        ?: throw IllegalArgumentException(
                            "Unsupported map key type at $path: ${rawKey?.javaClass?.name ?: "null"} (only String keys are supported)"
                        )
                    mapped[key] = toJsonElement(rawVal, "$path.$key")
                }
                JsonObject(mapped)
            }
            is Iterable<*> -> {
                val list = value.mapIndexed { index, element ->
                    toJsonElement(element, "$path[$index]")
                }
                JsonArray(list)
            }
            else -> throw IllegalArgumentException("Unsupported payload type at $path: ${value.javaClass.name}")
        }
    }

    private fun JsonElement.toValidatedCanonicalValue(path: String): Any? {
        return when (this) {
            JsonNull -> null
            is JsonPrimitive -> {
                if (isString) {
                    content
                } else {
                    booleanOrNull ?: longOrNull ?: run {
                        if (isIntegerLiteral(content)) {
                            throw IllegalArgumentException(
                                "Unsupported integer value outside 64-bit signed Long range at $path: $content (serialize large integers as String)"
                            )
                        }
                        doubleOrNull?.takeIf { it.isFinite() }
                            ?: throw IllegalArgumentException("Unsupported numeric value at $path: $content")
                    }
                }
            }
            is JsonObject -> {
                val result = LinkedHashMap<String, Any?>(size)
                for ((key, value) in entries) {
                    result[key] = value.toValidatedCanonicalValue("$path.$key")
                }
                Collections.unmodifiableMap(result)
            }
            is JsonArray -> {
                val result = ArrayList<Any?>(size)
                for (index in indices) {
                    result.add(this[index].toValidatedCanonicalValue("$path[$index]"))
                }
                Collections.unmodifiableList(result)
            }
        }
    }

    private fun isIntegerLiteral(raw: String): Boolean {
        if (raw.isEmpty()) return false
        val start = if (raw[0] == '-') 1 else 0
        if (start == raw.length) return false
        for (i in start until raw.length) {
            if (raw[i] !in '0'..'9') return false
        }
        return true
    }

    private fun JsonElement.toCanonicalValue(): Any? {
        return when (this) {
            JsonNull -> null
            is JsonPrimitive -> {
                if (isString) {
                    content
                } else {
                    booleanOrNull ?: longOrNull ?: doubleOrNull?.takeIf { it.isFinite() } ?: content
                }
            }
            is JsonObject -> {
                val result = LinkedHashMap<String, Any?>(size)
                for ((key, value) in entries) {
                    result[key] = value.toCanonicalValue()
                }
                Collections.unmodifiableMap(result)
            }
            is JsonArray -> {
                val result = ArrayList<Any?>(size)
                for (element in this) {
                    result.add(element.toCanonicalValue())
                }
                Collections.unmodifiableList(result)
            }
        }
    }
}
