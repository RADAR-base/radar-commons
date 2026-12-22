package org.radarbase.keto

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.assertThrows
import org.radarbase.keto.radar.Ns
import java.net.InetSocketAddress
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/** Batch checks, single-tuple writes and connection reuse against a scripted stand-in (no Docker). */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Timeout(value = 60, unit = TimeUnit.SECONDS)
internal class KetoBatchAndSingleTupleTest {
    private lateinit var server: HttpServer
    private lateinit var base: String

    @Volatile private var handler: (HttpExchange) -> Unit = {}

    @BeforeAll
    fun start() {
        server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
            createContext("/") { ex -> ex.use { handler(it) } }
            executor = Executors.newCachedThreadPool()
            start()
        }
        base = "http://127.0.0.1:${server.address.port}"
    }

    @AfterAll
    fun stop() = server.stop(0)

    private fun HttpExchange.respond(status: Int, body: String) {
        val bytes = body.toByteArray()
        sendResponseHeaders(status, bytes.size.toLong())
        responseBody.write(bytes)
    }

    private fun projects(n: Int) = (1..n).map { KetoObject(Ns.PROJECT, "p$it") }

    /** Allows p2 and p4; [broken] is "error" (p4 fails inside a 200), "short" or "status". */
    private fun batchStub(sizes: MutableCollection<Int>, broken: String? = null): (HttpExchange) -> Unit = { ex ->
        assertEquals("/relation-tuples/batch/check", ex.requestURI.path)
        assertEquals("max-depth=10", ex.requestURI.query)
        val objects = Json.parseToJsonElement(ex.requestBody.readBytes().decodeToString())
            .jsonObject.getValue("tuples").jsonArray.map { it.jsonObject.getValue("object").jsonPrimitive.content }
        sizes += objects.size
        val results = (if (broken == "short") objects.drop(1) else objects).joinToString(",", """{"results":[""", "]}") {
            val failed = broken == "error" && it == "p4"
            if (failed) """{"allowed":false,"error":"broken"}""" else """{"allowed":${it == "p2" || it == "p4"}}"""
        }
        ex.respond(if (broken == "status") 500 else 200, results)
    }

    @Test
    fun batch_check_keeps_the_allowed_objects_in_batches_of_ten() = runBlocking {
        val sizes = ConcurrentLinkedQueue<Int>()
        handler = batchStub(sizes)
        val allowed = KetoReadClient(base).batchCheck(projects(25) + projects(3), "PROJECT_READ", "alice")
        assertEquals(setOf("p2", "p4"), allowed.map { it.id }.toSet())
        // Keto refuses batches over its default limit.max_batch_size of 10
        assertEquals(listOf(5, 10, 10), sizes.sorted())
        sizes.clear()
        assertEquals(emptySet<KetoObject>(), KetoReadClient(base).batchCheck(emptyList(), "PROJECT_READ", "alice"))
        assertTrue(sizes.isEmpty())
    }

    @Test
    fun batch_check_with_any_broken_answer_throws() {
        for (broken in listOf("error", "short", "status")) {
            handler = batchStub(ConcurrentLinkedQueue(), broken)
            assertThrows<KetoException>(broken) {
                runBlocking { KetoReadClient(base).batchCheck(projects(25), "PROJECT_READ", "alice") }
            }
        }
    }

    @Test
    fun delete_and_put_fail_on_404() = runBlocking {
        // Keto answers 204 when deleting a tuple that is already gone (see KetoFilterAndSingleTupleRealTest),
        // so a 404 means the request never reached Keto's admin API: a revocation must not pass silently.
        val tuple = RelationTuple(KetoObject(Ns.PROJECT, "p"), "admins", subjectId = "u")
        val write = KetoWriteClient(base)
        handler = { it.sendResponseHeaders(404, -1) }
        assertThrows<KetoException> { runBlocking { write.delete(tuple) } }
        assertThrows<KetoException> { runBlocking { write.put(tuple) } }
        handler = { it.sendResponseHeaders(500, -1) }
        assertThrows<KetoException> { runBlocking { write.delete(tuple) } }
        assertThrows<KetoException> { runBlocking { write.put(tuple) } }
        Unit
    }

    @Test
    fun connections_are_reused() {
        val clientPorts = java.util.Collections.synchronizedSet(mutableSetOf<Int>())
        // Its own port: connections that earlier tests left pooled would be counted otherwise.
        val own = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
            createContext("/") { ex ->
                ex.use {
                    clientPorts += it.remoteAddress.port
                    it.requestBody.readBytes()
                    it.respond(200, """{"allowed":false}""")
                }
            }
            start()
        }
        try {
            val read = KetoReadClient("http://127.0.0.1:${own.address.port}")
            repeat(20) { runBlocking { assertFalse(read.check(KetoObject.PLATFORM, "X", "u")) } }
        } finally {
            own.stop(0)
        }
        assertTrue(clientPorts.size <= 2, "connections: ${clientPorts.size}")
    }
}
