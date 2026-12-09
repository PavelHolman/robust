package robust.app.payment

import arrow.core.Either
import arrow.core.left
import arrow.core.right
import arrow.resilience.CircuitBreaker
import arrow.resilience.Schedule
import arrow.resilience.retry
import io.ktor.client.HttpClient
import io.ktor.client.call.body
import io.ktor.client.request.header
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.http.ContentType
import io.ktor.http.HttpStatusCode
import io.ktor.http.contentType
import io.opentelemetry.api.trace.SpanKind
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.Serializable
import robust.AppContext
import robust.domain.Money
import robust.infra.coordination.DistributedSemaphore
import robust.infra.coordination.RateLimiter
import robust.infra.telemetry.Telemetry
import robust.infra.telemetry.attrs
import kotlin.coroutines.cancellation.CancellationException
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

@Serializable
data class ChargeRequest(val idempotencyKey: String, val amount: Money)

@Serializable
data class ChargeReceipt(val chargeId: String)

/** Expected outcomes of talking to a payment provider. */
sealed interface PaymentError {
    /** The business said no. Retrying will not help → compensate. */
    data class Declined(val reason: String) : PaymentError

    /** The provider is unhealthy or we are shedding load. Try again later. */
    data class Unavailable(val reason: String) : PaymentError
}

/** A *transient defect* (timeout, 5xx, network): the only thing the retry layer retries. */
class TransientPaymentFailure(message: String, cause: Throwable? = null) : RuntimeException(message, cause)

/** The port the domain depends on. Everything below is an implementation or a wrapper of it. */
interface PaymentGateway {
    suspend fun charge(request: ChargeRequest): Either<PaymentError, ChargeReceipt>
    suspend fun refund(idempotencyKey: String): Either<PaymentError, Unit>
}

// ───────────────────────────── Adapter ─────────────────────────────

@Serializable private data class PspChargeBody(val amountCents: Long, val currency: String)
@Serializable data class PspChargeResponse(val chargeId: String)
@Serializable data class PspErrorBody(val reason: String)

/**
 * Adapter pattern: translates the provider's HTTP vocabulary (status codes, JSON bodies,
 * an Idempotency-Key header) into the [PaymentGateway] port's typed results.
 */
class HttpPaymentGateway(private val client: HttpClient, private val baseUrl: String) : PaymentGateway {
    override suspend fun charge(request: ChargeRequest): Either<PaymentError, ChargeReceipt> {
        val response = transient("charge") {
            client.post("$baseUrl/psp/charges") {
                header("Idempotency-Key", request.idempotencyKey)
                contentType(ContentType.Application.Json)
                setBody(PspChargeBody(request.amount.cents, request.amount.currency))
            }
        }
        return when {
            response.status == HttpStatusCode.Created || response.status == HttpStatusCode.OK ->
                ChargeReceipt(response.body<PspChargeResponse>().chargeId).right()
            response.status == HttpStatusCode.PaymentRequired ->
                PaymentError.Declined(response.body<PspErrorBody>().reason).left()
            response.status.value >= 500 -> throw TransientPaymentFailure("PSP answered ${response.status}")
            else -> error("Unexpected PSP response ${response.status}") // a defect, not retried
        }
    }

    override suspend fun refund(idempotencyKey: String): Either<PaymentError, Unit> {
        val response = transient("refund") { client.post("$baseUrl/psp/refunds/$idempotencyKey") }
        return when {
            response.status.value in 200..299 || response.status == HttpStatusCode.NotFound -> Unit.right()
            response.status.value >= 500 -> throw TransientPaymentFailure("PSP answered ${response.status}")
            else -> error("Unexpected PSP response ${response.status}")
        }
    }

    private suspend fun <A> transient(operation: String, block: suspend () -> A): A =
        try {
            block()
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            throw TransientPaymentFailure("PSP $operation failed: ${e.message}", e)
        }
}

// ───────────────────── Decorators (via Kotlin's `by` delegation) ─────────────────────
// Each wrapper implements PaymentGateway *by* the gateway it wraps, so it only overrides
// what it changes - the Delegate pattern doing the Decorator pattern's boilerplate.

/** Bounds each attempt. `withTimeout` cancels the in-flight HTTP call. */
class TimeoutPaymentGateway(private val inner: PaymentGateway, private val timeout: Duration) : PaymentGateway by inner {
    override suspend fun charge(request: ChargeRequest) =
        withTimeoutOrNull(timeout) { inner.charge(request) }
            ?: throw TransientPaymentFailure("PSP charge timed out after $timeout")
}

/** Retries transient defects only; Declined/Unavailable are values and pass straight through. */
class RetryingPaymentGateway(private val inner: PaymentGateway, private val schedule: Schedule<Throwable, *>) : PaymentGateway by inner {
    override suspend fun charge(request: ChargeRequest) = schedule.retry { inner.charge(request) }
    override suspend fun refund(idempotencyKey: String) = schedule.retry { inner.refund(idempotencyKey) }
}

/** Fails fast while the provider is known to be down, instead of piling up timeouts. */
class CircuitBreakingPaymentGateway(private val inner: PaymentGateway, private val breaker: CircuitBreaker) : PaymentGateway by inner {
    override suspend fun charge(request: ChargeRequest): Either<PaymentError, ChargeReceipt> =
        try {
            breaker.protectOrThrow { inner.charge(request) }
        } catch (e: CircuitBreaker.ExecutionRejected) {
            PaymentError.Unavailable("circuit open").left()
        } catch (e: TransientPaymentFailure) {
            PaymentError.Unavailable(e.message ?: "transient failure").left()
        }
}

/**
 * Proxy pattern: same interface, but controls *access* to the real subject - a cluster-wide
 * rate limit (GCRA) and a cluster-wide concurrency cap (distributed semaphore). These hold
 * across every node, which an in-process Semaphore could not.
 */
class GuardedPaymentGateway(
    private val inner: PaymentGateway,
    private val app: AppContext,
    private val bulkhead: DistributedSemaphore,
    private val callsPerSecond: Int,
    private val permitWait: Duration,
) : PaymentGateway by inner {
    override suspend fun charge(request: ChargeRequest): Either<PaymentError, ChargeReceipt> = context(app) {
        when (val decision = RateLimiter.acquire("psp:charges", limit = callsPerSecond, period = 1.seconds)) {
            is RateLimiter.Decision.Denied ->
                PaymentError.Unavailable("rate limited, retry in ${decision.retryAfter}").left()
            RateLimiter.Decision.Allowed -> {
                // Waiting for a permit is bounded; the call itself is bounded by the timeout layer inside.
                val slot = withTimeoutOrNull(permitWait) { bulkhead.acquire() }
                    ?: return@context PaymentError.Unavailable("bulkhead full").left()
                try {
                    inner.charge(request)
                } finally {
                    withContext(NonCancellable) { bulkhead.release(slot) }
                }
            }
        }
    }
}

/** Tracing decorator: one CLIENT span per logical call, around all the resilience layers. */
class TracedPaymentGateway(private val inner: PaymentGateway, private val telemetry: Telemetry) : PaymentGateway {
    override suspend fun charge(request: ChargeRequest) =
        telemetry.span("payment charge", SpanKind.CLIENT, attributes = attrs("payment.idempotency_key" to request.idempotencyKey)) { span ->
            inner.charge(request).also { result ->
                span.setAttribute("payment.outcome", result.fold({ it::class.simpleName.orEmpty() }, { "charged" }))
            }
        }

    override suspend fun refund(idempotencyKey: String) =
        telemetry.span("payment refund", SpanKind.CLIENT, attributes = attrs("payment.idempotency_key" to idempotencyKey)) {
            inner.refund(idempotencyKey)
        }
}

// ───────────────────────────── Builder ─────────────────────────────

/**
 * Builder pattern: assembles the decorator stack in a readable order. The first layer
 * declared wraps the raw adapter; the last one is what callers talk to.
 */
class PaymentGatewayBuilder(private val adapter: PaymentGateway) {
    private val layers = mutableListOf<(PaymentGateway) -> PaymentGateway>()

    fun timeout(perAttempt: Duration) { layers += { TimeoutPaymentGateway(it, perAttempt) } }
    fun retry(schedule: Schedule<Throwable, *>) { layers += { RetryingPaymentGateway(it, schedule) } }
    fun circuitBreaker(breaker: CircuitBreaker) { layers += { CircuitBreakingPaymentGateway(it, breaker) } }
    fun guarded(app: AppContext, bulkhead: DistributedSemaphore, callsPerSecond: Int, permitWait: Duration) {
        layers += { GuardedPaymentGateway(it, app, bulkhead, callsPerSecond, permitWait) }
    }
    fun traced(telemetry: Telemetry) { layers += { TracedPaymentGateway(it, telemetry) } }

    fun build(): PaymentGateway = layers.fold(adapter) { gateway, layer -> layer(gateway) }
}

fun paymentGateway(adapter: PaymentGateway, configure: PaymentGatewayBuilder.() -> Unit): PaymentGateway =
    PaymentGatewayBuilder(adapter).apply(configure).build()
