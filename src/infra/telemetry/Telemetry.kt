package robust.infra.telemetry

import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics.DoubleHistogram
import io.opentelemetry.api.metrics.LongCounter
import io.opentelemetry.api.trace.Span
import io.opentelemetry.api.trace.SpanKind
import io.opentelemetry.api.trace.StatusCode
import io.opentelemetry.api.trace.Tracer
import io.opentelemetry.context.Context
import io.opentelemetry.context.propagation.TextMapGetter
import io.opentelemetry.context.propagation.TextMapSetter
import io.opentelemetry.extension.kotlin.asContextElement
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.autoconfigure.AutoConfiguredOpenTelemetrySdk
import kotlinx.coroutines.withContext
import java.util.concurrent.ConcurrentHashMap
import kotlin.coroutines.cancellation.CancellationException

/**
 * Traces, metrics and logs through one OpenTelemetry SDK, configured from the standard
 * OTEL_* environment variables (endpoint, sampler, ...). Each node reports its own
 * `service.instance.id`, so per-node behaviour stays visible after scaling out.
 */
class Telemetry(val otel: OpenTelemetry) {
    val tracer: Tracer = otel.getTracer("robust")
    private val meter = otel.getMeter("robust")
    private val propagator = otel.propagators.textMapPropagator

    // ── Metrics ──
    val commands: LongCounter = meter.counterBuilder("robust.actor.commands")
        .setDescription("Actor commands processed, by kind and outcome").build()
    val jobs: LongCounter = meter.counterBuilder("robust.queue.jobs")
        .setDescription("Queue jobs handled, by queue and outcome").build()
    val jobDuration: DoubleHistogram = meter.histogramBuilder("robust.queue.job.duration")
        .setUnit("ms").setDescription("Handler latency per queue").build()
    val workflows: LongCounter = meter.counterBuilder("robust.workflow.runs")
        .setDescription("Workflow executions, by workflow and outcome").build()
    val rateLimit: LongCounter = meter.counterBuilder("robust.ratelimit.decisions").build()
    val circuitTransitions: LongCounter = meter.counterBuilder("robust.circuit.transitions").build()

    /** Sampled by the cluster-singleton maintenance job; reported by whichever node holds it. */
    val queueDepths = ConcurrentHashMap<String, Long>()

    init {
        meter.gaugeBuilder("robust.queue.depth").ofLongs().buildWithCallback { gauge ->
            queueDepths.forEach { (queue, depth) -> gauge.record(depth, attrs("queue" to queue)) }
        }
    }

    // ── Context propagation across async hops (outbox → queue → workflow → actor) ──

    /** W3C `traceparent` of the current span, stored next to every persisted message. */
    fun currentTraceparent(): String? {
        val carrier = mutableMapOf<String, String>()
        propagator.inject(Context.current(), carrier, MapSetter)
        return carrier["traceparent"]
    }

    /** Rebuilds the producer's context so the consumer span continues the same trace. */
    fun contextOf(traceparent: String?): Context =
        if (traceparent == null) Context.current()
        else propagator.extract(Context.root(), mapOf("traceparent" to traceparent), MapGetter)

    /**
     * Runs [block] in a new span. The span is installed into the coroutine context, so it
     * survives suspension and thread hops, and `Context.current()` works inside JDBC code.
     */
    suspend fun <A> span(
        name: String,
        kind: SpanKind = SpanKind.INTERNAL,
        parent: Context = Context.current(),
        attributes: Attributes = Attributes.empty(),
        block: suspend (Span) -> A,
    ): A {
        val span = tracer.spanBuilder(name).setParent(parent).setSpanKind(kind).setAllAttributes(attributes).startSpan()
        return try {
            withContext(parent.with(span).asContextElement()) { block(span) }
        } catch (e: CancellationException) {
            span.setAttribute("cancelled", true)
            throw e
        } catch (e: Throwable) {
            span.recordException(e)
            span.setStatus(StatusCode.ERROR, e.message ?: e::class.simpleName.orEmpty())
            throw e
        } finally {
            span.end()
        }
    }

    private object MapSetter : TextMapSetter<MutableMap<String, String>> {
        override fun set(carrier: MutableMap<String, String>?, key: String, value: String) {
            carrier?.put(key, value)
        }
    }

    private object MapGetter : TextMapGetter<Map<String, String>> {
        @Suppress("OVERRIDE_DEPRECATION") // still abstract in the interface, so it must be implemented
        override fun keys(carrier: Map<String, String>): Iterable<String> = carrier.keys
        override fun get(carrier: Map<String, String>?, key: String): String? = carrier?.get(key)
    }

    companion object {
        /** Factory: OTLP exporters configured from OTEL_* env vars, with sensible defaults. */
        fun autoConfigured(nodeId: String): OpenTelemetrySdk =
            AutoConfiguredOpenTelemetrySdk.builder()
                .addPropertiesSupplier {
                    mapOf(
                        "otel.service.name" to (System.getenv("OTEL_SERVICE_NAME") ?: "robust"),
                        "otel.resource.attributes" to "service.instance.id=$nodeId",
                        "otel.metric.export.interval" to "10000",
                    )
                }
                .build()
                .openTelemetrySdk
    }
}

fun attrs(vararg pairs: Pair<String, String>): Attributes =
    Attributes.builder().apply { pairs.forEach { (k, v) -> put(AttributeKey.stringKey(k), v) } }.build()
