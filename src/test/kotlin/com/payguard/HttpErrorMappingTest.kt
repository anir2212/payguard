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
                get("/date") { call.respond(LocalDate.parse(call.request.queryParameters["date"]!!).toString()) }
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
    }
}
