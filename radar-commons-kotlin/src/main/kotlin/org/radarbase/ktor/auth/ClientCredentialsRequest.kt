package org.radarbase.ktor.auth

import io.ktor.client.HttpClient
import io.ktor.client.request.HttpRequestBuilder
import io.ktor.client.request.forms.submitForm
import io.ktor.client.statement.HttpResponse
import io.ktor.http.Parameters

/** Posts the client credentials grant of [config], which must have a client ID and secret. */
internal suspend fun HttpClient.submitClientCredentials(
    config: ClientCredentialsConfig,
    block: HttpRequestBuilder.() -> Unit,
): HttpResponse = submitForm(
    url = config.tokenUrl,
    formParameters = Parameters.build {
        append("grant_type", "client_credentials")
        append("client_id", requireNotNull(config.clientId))
        append("client_secret", requireNotNull(config.clientSecret))
        config.scope?.let { append("scope", it) }
        config.audience?.let { append("audience", it) }
    },
    block = block,
)
