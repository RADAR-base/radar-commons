package org.radarbase.ktor.auth

import io.ktor.client.HttpClient
import io.ktor.client.plugins.expectSuccess
import io.ktor.client.request.accept
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.isSuccess
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.Json
import java.io.IOException
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeMark
import kotlin.time.TimeSource

/**
 * Access tokens from the OAuth 2.0 client credentials grant, for callers that set the
 * `Authorization` header themselves. A token is cached until [refreshMargin] before it expires;
 * one without a lifetime is not cached. Concurrent callers share one request.
 *
 * The [httpClient] needs no plugins and is not closed here.
 */
class ClientCredentialsTokenSource(
    private val config: ClientCredentialsConfig,
    private val httpClient: HttpClient,
    private val refreshMargin: Duration = 60.seconds,
    private val requestTimeout: Duration = 10.seconds,
    private val timeSource: TimeSource = TimeSource.Monotonic,
) {
    private val mutex = Mutex()
    private var cached: Pair<String, TimeMark>? = null

    init {
        requireNotNull(config.clientId) { "Missing client ID" }
        requireNotNull(config.clientSecret) { "Missing client secret" }
    }

    /**
     * A valid access token.
     * @throws IOException if the token endpoint cannot be reached in time or does not return a token.
     */
    suspend fun token(): String = mutex.withLock {
        cached?.let { (token, refreshAt) -> if (!refreshAt.hasPassedNow()) return@withLock token }
        // Measured from before the request, so the cached lifetime is never longer than the real one.
        val start = timeSource.markNow()
        val result = withTimeoutOrNull(requestTimeout) { fetch() }
            ?: throw IOException("Token request timed out")
        val token = result.accessToken ?: throw IOException("Token response has no access token")
        cached = token to start + (result.expiresIn.seconds - refreshMargin)
        token
    }

    private suspend fun fetch(): OAuth2AccessToken {
        val response = httpClient.submitClientCredentials(config) {
            expectSuccess = false
            accept(ContentType.Application.Json)
        }
        if (!response.status.isSuccess()) {
            throw IOException("Token request failed with HTTP ${response.status.value}")
        }
        return try {
            json.decodeFromString<OAuth2AccessToken>(response.bodyAsText())
        } catch (ex: SerializationException) {
            // The cause quotes the response, which may hold a token.
            throw IOException("Token response is malformed")
        }
    }

    private companion object {
        val json = Json { ignoreUnknownKeys = true }
    }
}
