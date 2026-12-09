package robust

import arrow.fx.coroutines.ResourceScope
import arrow.fx.coroutines.autoCloseable
import arrow.resilience.CircuitBreaker
import arrow.resilience.Schedule
import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import io.ktor.client.HttpClient
import io.ktor.client.engine.cio.CIO
import io.ktor.serialization.kotlinx.json.json
import io.opentelemetry.instrumentation.ktor.v3_0.KtorClientTelemetry
import io.opentelemetry.instrumentation.logback.appender.v1_0.OpenTelemetryAppender
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.flywaydb.core.Flyway
import robust.app.CheckoutFacade
import robust.app.OrderActor
import robust.app.checkoutWorkflow
import robust.app.orderConsumers
import robust.app.payment.HttpPaymentGateway
import robust.app.payment.PaymentGateway
import robust.app.payment.TransientPaymentFailure
import robust.app.payment.paymentGateway
import robust.infra.actor.ActorSystem
import robust.infra.coordination.DistributedSemaphore
import robust.infra.coordination.runAsClusterSingleton
import robust.infra.db.Database
import robust.infra.db.Notifications
import robust.infra.messaging.OutboxRelay
import robust.infra.messaging.PostgresQueueTransport
import robust.infra.telemetry.Telemetry
import robust.infra.telemetry.attrs
import robust.infra.workflow.WorkflowEngine
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import io.ktor.client.plugins.contentnegotiation.ContentNegotiation as ClientContentNegotiation

/** The composition root. Also the [AppContext] every context-parameter function receives. */
class Dependencies(
    override val config: Config,
    override val db: Database,
    override val telemetry: Telemetry,
    override val notifications: Notifications,
    val actors: ActorSystem,
    val facade: CheckoutFacade,
    val payments: PaymentGateway,
    val paymentBreaker: CircuitBreaker,
) : AppContext

private class Infra(
    override val config: Config,
    override val db: Database,
    override val telemetry: Telemetry,
    override val notifications: Notifications,
) : AppContext

/**
 * Factory for the whole object graph, built from Arrow [ResourceScope] resources.
 * Release runs in reverse order of acquisition, which gives a correct graceful shutdown:
 * background work stops → HTTP client closes → connection pool closes → telemetry flushes.
 */
suspend fun ResourceScope.dependencies(config: Config): Dependencies {
    val otel = install({ Telemetry.autoConfigured(config.nodeId) }) { sdk, _ -> sdk.close() }
    OpenTelemetryAppender.install(otel) // ship Logback logs over OTLP, correlated with traces
    val telemetry = Telemetry(otel)

    val dataSource = autoCloseable {
        HikariDataSource(
            HikariConfig().apply {
                jdbcUrl = config.db.url
                username = config.db.user
                password = config.db.password
                maximumPoolSize = config.db.poolSize
                poolName = "robust-${config.nodeId}"
            },
        )
    }
    // Safe with many nodes starting at once: Flyway serialises migrations with a Postgres advisory lock.
    withContext(Dispatchers.IO) { Flyway.configure().dataSource(dataSource).load().migrate() }

    val infra = Infra(
        config = config,
        db = Database(dataSource, parallelism = config.db.poolSize),
        telemetry = telemetry,
        notifications = Notifications(
            config.db.url, config.db.user, config.db.password,
            channels = listOf("queue", "mailbox", "mailbox_reply", "events", "outbox", "workflows"),
        ),
    )

    val http = autoCloseable {
        HttpClient(CIO) {
            install(ClientContentNegotiation) { json(AppJson.json) }
            install(KtorClientTelemetry) { setOpenTelemetry(otel) }
        }
    }

    // Installed after the pool and the client, so it is cancelled *before* they close.
    val background = install({ CoroutineScope(SupervisorJob() + Dispatchers.Default + CoroutineName("background")) }) { scope, _ ->
        scope.coroutineContext.job.cancelAndJoin()
    }

    // Per-node view of the provider's health (not coordination - each node observes for itself).
    val breaker = CircuitBreaker(
        resetTimeout = 5.seconds,
        openingStrategy = CircuitBreaker.OpeningStrategy.Count(5),
        exponentialBackoffFactor = 2.0,
        maxResetTimeout = 60.seconds,
    )
        .doOnOpen { telemetry.circuitTransitions.add(1, attrs("state" to "open")) }
        .doOnHalfOpen { telemetry.circuitTransitions.add(1, attrs("state" to "half-open")) }
        .doOnClosed { telemetry.circuitTransitions.add(1, attrs("state" to "closed")) }

    val bulkhead = DistributedSemaphore("psp", permits = 8, ttl = 30.seconds)
    context(infra) { bulkhead.ensureSlots() }

    val payments = paymentGateway(HttpPaymentGateway(http, config.psp.baseUrl)) {
        timeout(perAttempt = 2.seconds)
        retry(
            Schedule.exponential<Throwable>(100.milliseconds).jittered()
                .and(Schedule.recurs(3))
                .doWhile { error, _ -> error is TransientPaymentFailure },
        )
        circuitBreaker(breaker)
        guarded(infra, bulkhead, callsPerSecond = 50, permitWait = 2.seconds)
        traced(telemetry)
    }

    val actors = ActorSystem(background, listOf(OrderActor))
    val checkout = checkoutWorkflow(infra, actors, payments)
    val workflows = WorkflowEngine(background, listOf(checkout))
    val consumers = orderConsumers(workflows, checkout, infra)
    val relay = OutboxRelay(PostgresQueueTransport)
    val facade = CheckoutFacade(infra, actors, background)

    context(infra) {
        infra.notifications.start(background)
        actors.start()
        workflows.start()
        consumers.forEach { it.start(background) }
        background.launch { relay.run() }
        background.launch { runAsClusterSingleton("maintenance", ttl = 15.seconds) { maintenance() } }
    }

    return Dependencies(config, infra.db, telemetry, infra.notifications, actors, facade, payments, breaker)
}
