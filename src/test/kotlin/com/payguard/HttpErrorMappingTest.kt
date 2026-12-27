package com.payguard

import com.payguard.domain.ChangeStateRequest
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import io.ktor.server.request.receive
import io.ktor.server.response.respond
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.routing
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.LocalDate

/** Needs no database: it installs the real error mapping in front of two stand-in routes. */
class HttpErrorMappingTest {
    companion object {
        private val server = embeddedServer(Netty, port = 0, host = "127.0.0.1") {
            payGuardHttp()
            routing {
                post("/body") { call.respond(call.receive<ChangeStateRequest>()) }
                get("/date") { call.respond(parseQueryDate(call.request.queryParameters["date"]).toString()) }
                // A parse failure that is not about caller input must not be reported as a 400.
                get("/internal-date") { call.respond(LocalDate.parse("not-a-stored-date").toString()) }
            }
        }.start()
        private val base = "http://127.0.0.1:" + runBlocking { server.engine.resolvedConnectors().first().port }

        @AfterAll
        @JvmStatic
        fun stop() {
            server.stop(0, 1000)
        }
    }

    private val client = HttpClient.newHttpClient()

    private fun status(request: HttpRequest.Builder): Int =
        client.send(request.build(), HttpResponse.BodyHandlers.ofString()).statusCode()

    private fun post(contentType: String, body: String) = status(
        HttpRequest.newBuilder(URI("$base/body")).header("Content-Type", contentType)
            .POST(HttpRequest.BodyPublishers.ofString(body)))

    @Test
    fun callerMistakesAreNotReportedAsServerFaults() {
        assertEquals(400, post("application/json", "{bad"))
        assertEquals(400, post("application/json", "{}"))
        assertEquals(415, post("text/xml", "<x/>"))
        assertEquals(400, status(HttpRequest.newBuilder(URI("$base/date?date=nope"))))
        assertEquals(400, status(HttpRequest.newBuilder(URI("$base/date"))))
        assertEquals(400, status(HttpRequest.newBuilder(URI("$base/date?date="))))
    }

    @Test
    fun validQueryDateIsAccepted() {
        val response = client.send(HttpRequest.newBuilder(URI("$base/date?date=2026-12-23")).build(),
            HttpResponse.BodyHandlers.ofString())
        assertEquals(200, response.statusCode())
    }

    @Test
    fun internalDateParseFailureIsAServerFault() {
        assertEquals(500, status(HttpRequest.newBuilder(URI("$base/internal-date"))))
    }
}
