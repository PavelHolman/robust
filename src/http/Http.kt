package robust.http

import arrow.core.NonEmptyList
import arrow.core.getOrElse
import arrow.core.raise.either
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.serialization.kotlinx.json.json
import io.ktor.server.application.Application
import io.ktor.server.application.ApplicationCall
import io.ktor.server.application.install
import io.ktor.server.plugins.BadRequestException
import io.ktor.server.plugins.contentnegotiation.ContentNegotiation
import io.ktor.server.plugins.statuspages.StatusPages
import io.ktor.server.request.header
import io.ktor.server.request.receiveText
import io.ktor.server.response.header
import io.ktor.server.response.respond
import io.ktor.server.response.respondText
import io.ktor.server.routing.Route
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.routing
import io.ktor.server.sse.SSE
import io.ktor.server.sse.sse
import io.ktor.sse.ServerSentEvent
import io.opentelemetry.api.trace.Span
import io.opentelemetry.instrumentation.ktor.v3_0.KtorServerTelemetry
import kotlinx.serialization.SerializationException
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonElement
import org.slf4j.LoggerFactory
import robust.AppJson
import robust.Dependencies
import robust.app.CheckoutFacade.PlaceResult
import robust.app.payment.fakePaymentProvider
import robust.domain.FieldError
import robust.domain.OrderError
import robust.domain.PlaceOrderRequest
import robust.domain.ValidPlaceOrder
import robust.domain.validate
import robust.infra.Idempotency
import robust.infra.coordination.RateLimiter
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

/** RFC 9457 problem details. */
@Serializable
data class Problem(
    val type: String,
    val title: String,
    val status: Int,
    val detail: String? = null,
    val errors: List<FieldError>? = null,
    val traceId: String? = null,
)

@Serializable
data class PlacedResponse(val orderId: String, val status: String, val version: Int? = null, val location: String)

private val log = LoggerFactory.getLogger("robust.http")

private fun problem(status: HttpStatusCode, type: String, detail: String? = null, errors: List<FieldError>? = null) =
    Problem(type, status.description, status.value, detail, errors, Span.current().spanContext.traceId)

private suspend fun ApplicationCall.respondProblem(status: HttpStatusCode, type: String, detail: String? = null, errors: List<FieldError>? = null) =
    respond(status, problem(status, type, detail, errors))

context(deps: Dependencies)
fun Application.configureHttp() {
    install(KtorServerTelemetry) { setOpenTelemetry(deps.telemetry.otel) }
    install(ContentNegotiation) { json(AppJson.json) }
    install(SSE)
    install(StatusPages) {
        // Malformed JSON or a body that violates the schema: the client's fault.
        exception<BadRequestException> { call, cause ->
            call.respondProblem(HttpStatusCode.BadRequest, "bad-request", cause.message)
        }
        // Anything else is a defect: log it with the trace id, hide internals from the client.
        exception<Throwable> { call, cause ->
            log.error("Unhandled defect", cause)
            call.respondProblem(HttpStatusCode.InternalServerError, "defect", "Something went wrong; quote the traceId.")
        }
    }
    routing {
        orderRoutes()
        fakePaymentProvider()
        get("/health") { call.respond(mapOf("status" to "ok", "node" to deps.config.nodeId)) }
        get("/admin/node") {
            call.respond(
                NodeInfo(
                    node = deps.config.nodeId,
                    activeActors = deps.actors.activeOnThisNode,
                    watchedStreams = deps.facade.watchedStreams,
                    paymentCircuit = deps.paymentBreaker.state().toString(),
                ),
            )
        }
    }
}

@Serializable
data class NodeInfo(val node: String, val activeActors: Int, val watchedStreams: Int, val paymentCircuit: String)

context(deps: Dependencies)
private fun Route.orderRoutes() {
    post("/orders") {
        val key = call.request.header("Idempotency-Key")
            ?: return@post call.respondProblem(HttpStatusCode.BadRequest, "missing-idempotency-key", "Send an Idempotency-Key header")

        // 1. Schema: kotlinx.serialization rejects wrong shapes and types.
        val raw = call.receiveText()
        val request = try {
            AppJson.json.decodeFromString(PlaceOrderRequest.serializer(), raw)
        } catch (e: SerializationException) {
            return@post call.respondProblem(HttpStatusCode.BadRequest, "schema-violation", e.message)
        } catch (e: IllegalArgumentException) {
            return@post call.respondProblem(HttpStatusCode.BadRequest, "schema-violation", e.message)
        }

        // 2. Semantics: every problem at once, as typed values (Raise), not exceptions.
        val order = either<NonEmptyList<FieldError>, ValidPlaceOrder> { context(this) { request.validate() } }.getOrElse { errors ->
            return@post call.respondProblem(HttpStatusCode.UnprocessableEntity, "validation", errors = errors)
        }

        // 3. Cluster-wide rate limit per customer.
        val decision = RateLimiter.acquire("customer:${order.customerId}", limit = 30, period = 1.minutes, burst = 10)
        if (decision is RateLimiter.Decision.Denied) {
            call.response.header(HttpHeaders.RetryAfter, decision.retryAfter.inWholeSeconds.coerceAtLeast(1).toString())
            return@post call.respondProblem(HttpStatusCode.TooManyRequests, "rate-limited", "Retry after ${decision.retryAfter}")
        }

        // 4. Idempotency: replay, reject, or run exactly one attempt across all nodes.
        val scopeKey = "${order.customerId}:$key"
        when (val begin = Idempotency.begin("orders", scopeKey, Idempotency.hash(raw), lockFor = 30.seconds)) {
            is Idempotency.Begin.Replay -> {
                call.response.header("Idempotent-Replayed", "true")
                call.respondText(begin.body, ContentType.Application.Json, HttpStatusCode.fromValue(begin.status))
            }
            Idempotency.Begin.InProgress ->
                call.respondProblem(HttpStatusCode.Conflict, "in-progress", "A request with this Idempotency-Key is being processed")
            Idempotency.Begin.KeyReused ->
                call.respondProblem(HttpStatusCode.UnprocessableEntity, "key-reused", "Idempotency-Key was used with a different body")
            Idempotency.Begin.Started -> {
                val (status, body) = try {
                    render(deps.facade.placeOrder(order, key))
                } catch (e: Throwable) {
                    Idempotency.abandon("orders", scopeKey) // a defect must not be replayed forever
                    throw e
                }
                Idempotency.complete("orders", scopeKey, status.value, body)
                call.respondText(body, ContentType.Application.Json, status)
            }
        }
    }

    get("/orders/{id}") {
        val id = call.parameters["id"]!!
        val view = deps.facade.getOrder(id)
            ?: return@get call.respondProblem(HttpStatusCode.NotFound, "not-found", "No order $id")
        call.respond(view)
    }

    // Live updates as Server-Sent Events, closing after the order reaches a terminal state.
    sse("/orders/{id}/events") {
        val id = call.parameters["id"]!!
        deps.facade.watch(id).collect { event ->
            send(
                ServerSentEvent(
                    data = AppJson.json.encodeToString(JsonElement.serializer(), event.payload),
                    event = event.type,
                    id = event.version.toString(),
                ),
            )
        }
    }
}

private fun render(result: PlaceResult): Pair<HttpStatusCode, String> = when (result) {
    is PlaceResult.Placed -> HttpStatusCode.Created to AppJson.json.encodeToString(
        PlacedResponse.serializer(),
        PlacedResponse(result.reply.orderId, result.reply.status.name, result.reply.version, "/orders/${result.reply.orderId}"),
    )
    is PlaceResult.Pending -> HttpStatusCode.Accepted to AppJson.json.encodeToString(
        PlacedResponse.serializer(),
        PlacedResponse(result.orderId, "PENDING", null, "/orders/${result.orderId}"),
    )
    is PlaceResult.Rejected -> {
        val status = when (result.error) {
            is OrderError.AlreadyPlaced, is OrderError.InvalidTransition -> HttpStatusCode.Conflict
            is OrderError.NotFound -> HttpStatusCode.NotFound
        }
        status to AppJson.json.encodeToString(Problem.serializer(), problem(status, "order-rejected", result.error.toString()))
    }
}
