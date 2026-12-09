package robust.app.payment

import io.ktor.http.HttpStatusCode
import io.ktor.server.request.header
import io.ktor.server.request.receive
import io.ktor.server.response.respond
import io.ktor.server.routing.Route
import io.ktor.server.routing.post
import io.ktor.server.routing.route
import kotlinx.coroutines.delay
import kotlinx.serialization.Serializable
import robust.AppContext
import robust.infra.Idempotency
import robust.infra.db.execute
import kotlin.random.Random

@Serializable
private data class ChargeBody(val amountCents: Long, val currency: String)

/**
 * A deliberately unreliable payment provider, served by every node, so the resilience
 * stack has something real to fight: random latency, random 503s, declines above a limit.
 * Like a real PSP it deduplicates charges by Idempotency-Key.
 */
context(app: AppContext)
fun Route.fakePaymentProvider() = route("/psp") {
    val psp = app.config.psp

    post("/charges") {
        val key = call.request.header("Idempotency-Key")
            ?: return@post call.respond(HttpStatusCode.BadRequest, PspErrorBody("Idempotency-Key required"))
        val body = call.receive<ChargeBody>()
        delay(psp.latency * Random.nextDouble(0.5, 3.0)) // sometimes slower than the client's timeout
        if (Random.nextDouble() < psp.failureRate) {
            return@post call.respond(HttpStatusCode.ServiceUnavailable, PspErrorBody("try again later"))
        }
        if (body.amountCents > 500_000) {
            return@post call.respond(HttpStatusCode.PaymentRequired, PspErrorBody("insufficient funds"))
        }
        app.db.transaction {
            execute(
                "insert into psp_charges (idempotency_key, amount_cents, currency) values (?, ?, ?) on conflict do nothing",
                key, body.amountCents, body.currency,
            )
        }
        call.respond(HttpStatusCode.Created, PspChargeResponse("ch_" + Idempotency.hash(key).take(16)))
    }

    post("/refunds/{key}") {
        val key = call.parameters["key"]!!
        val refunded = app.db.transaction {
            execute("update psp_charges set refunded = true where idempotency_key = ?", key)
        }
        call.respond(if (refunded == 1) HttpStatusCode.OK else HttpStatusCode.NotFound, PspErrorBody(if (refunded == 1) "refunded" else "no such charge"))
    }
}
