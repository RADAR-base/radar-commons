package org.radarbase.ktor.auth

import com.sun.net.httpserver.HttpServer
import io.ktor.client.HttpClient
import io.ktor.client.engine.cio.CIO
import io.ktor.client.plugins.auth.Auth
import io.ktor.client.plugins.contentnegotiation.ContentNegotiation
import io.ktor.client.request.get
import io.ktor.client.statement.bodyAsText
import io.ktor.serialization.kotlinx.json.json
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.assertThrows
import java.io.IOException
import java.net.InetSocketAddress
import java.net.URLDecoder
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TestTimeSource

@Timeout(value = 30, unit = TimeUnit.SECONDS)
internal class ClientCredentialsTest {
    private lateinit var server: HttpServer
    private lateinit var config: ClientCredentialsConfig
    private val client = HttpClient(CIO)
    private val issued = AtomicInteger()
    private val forms = ConcurrentLinkedQueue<Map<String, String>>()

    @Volatile private var status = 200

    @Volatile private var delayMillis = 0L

    @Volatile private var body: (Int) -> String = { """{"access_token":"t$it","expires_in":300}""" }

    @BeforeEach
    fun start() {
        server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
            createContext("/token") { ex ->
                ex.use {
                    forms += it.requestBody.readBytes().decodeToString().split('&').associate { pair ->
                        val (k, v) = pair.split('=', limit = 2)
                        k to URLDecoder.decode(v, Charsets.UTF_8)
                    }
                    Thread.sleep(delayMillis)
                    val bytes = body(issued.incrementAndGet()).toByteArray()
                    it.responseHeaders.add("Content-Type", "application/json")
                    it.sendResponseHeaders(status, bytes.size.toLong())
                    it.responseBody.write(bytes)
                }
            }
            createContext("/api") { ex ->
                ex.use {
                    val auth = it.requestHeaders.getFirst("Authorization")
                    if (auth == null) it.responseHeaders.add("WWW-Authenticate", "Bearer")
                    val bytes = (auth ?: "").toByteArray()
                    it.sendResponseHeaders(if (auth == null) 401 else 200, bytes.size.toLong())
                    it.responseBody.write(bytes)
                }
            }
            executor = Executors.newCachedThreadPool()
            start()
        }
        config = ClientCredentialsConfig(url("/token"), "id", "s&cret", scope = "a b", audience = "aud")
    }

    @AfterEach
    fun stop() {
        server.stop(0)
        client.close()
    }

    private fun url(path: String) = "http://127.0.0.1:${server.address.port}$path"

    private val expectedForm = mapOf(
        "grant_type" to "client_credentials",
        "client_id" to "id",
        "client_secret" to "s&cret",
        "scope" to "a b",
        "audience" to "aud",
    )

    @Test
    fun tokenIsCachedUntilTheMarginBeforeExpiry() = runBlocking {
        val time = TestTimeSource()
        val source = ClientCredentialsTokenSource(config, client, timeSource = time)
        assertEquals("t1", source.token())
        time += 239.seconds
        assertEquals("t1", source.token())
        time += 1.seconds
        assertEquals("t2", source.token())
        assertEquals(expectedForm, forms.first())
    }

    @Test
    fun tokenWithoutLifetimeIsNotCached() = runBlocking {
        body = { """{"access_token":"t$it"}""" }
        val source = ClientCredentialsTokenSource(config, client)
        assertEquals("t1", source.token())
        assertEquals("t2", source.token())
    }

    @Test
    fun concurrentCallersShareOneRequest() = runBlocking {
        delayMillis = 200
        val source = ClientCredentialsTokenSource(config, client)
        val tokens = coroutineScope { (1..20).map { async { source.token() } }.awaitAll() }
        assertEquals(setOf("t1"), tokens.toSet())
        assertEquals(1, issued.get())
    }

    @Test
    fun errorResponsesThrowWithoutEchoingTheBodyAndAreNotCached() = runBlocking {
        val source = ClientCredentialsTokenSource(config, client)
        for ((code, answer) in listOf(
            401 to """{"access_token":"leak","expires_in":300}""",
            500 to "leak",
            200 to "leak",
            200 to """{"expires_in":300}""",
        )) {
            status = code
            body = { answer }
            val e = assertThrows<IOException>("$code $answer") { runBlocking { source.token() } }
            assertFalse(generateSequence<Throwable>(e) { it.cause }.any { "leak" in it.message.orEmpty() }, "$e ${e.cause}")
        }
        status = 200
        body = { """{"access_token":"ok","expires_in":300}""" }
        assertEquals("ok", source.token())
    }

    @Test
    fun slowTokenEndpointTimesOut() {
        delayMillis = 3_000
        val source = ClientCredentialsTokenSource(config, client, requestTimeout = 200.milliseconds)
        assertThrows<IOException> { runBlocking { source.token() } }
    }

    @Test
    fun missingCredentialsAreRefused() {
        assertThrows<IllegalArgumentException> { ClientCredentialsTokenSource(config.copy(clientId = null), client) }
        assertThrows<IllegalArgumentException> { ClientCredentialsTokenSource(config.copy(clientSecret = null), client) }
    }

    @Test
    fun authPluginFetchesATokenWhenChallenged() = runBlocking {
        var flow: kotlinx.coroutines.flow.Flow<OAuth2AccessToken?>? = null
        HttpClient(CIO) {
            install(ContentNegotiation) { json() }
            install(Auth) { flow = clientCredentials(config) }
        }.use { authed ->
            assertEquals("Bearer t1", authed.get(url("/api")).bodyAsText())
            assertEquals("t1", flow!!.first()?.accessToken)
            assertEquals(expectedForm, forms.first())
        }
    }
}
