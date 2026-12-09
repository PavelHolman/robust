package robust.app

import arrow.fx.coroutines.parZip
import arrow.fx.coroutines.use
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.flow.onSubscription
import kotlinx.coroutines.flow.transformWhile
import kotlinx.coroutines.launch
import kotlinx.serialization.Serializable
import robust.AppContext
import robust.AppJson
import robust.domain.OrderCommand
import robust.domain.OrderError
import robust.domain.OrderReply
import robust.domain.OrderState
import robust.domain.ValidPlaceOrder
import robust.infra.RefCountedMap
import robust.infra.actor.ActorSystem
import robust.infra.db.queryOne
import robust.infra.eventstore.EventStore
import robust.infra.eventstore.StoredEvent
import java.util.UUID
import kotlin.time.Duration.Companion.seconds

@Serializable
data class ProjectionView(val status: String, val version: Int, val updatedAt: String)

@Serializable
data class OrderView(
    /** Strongly consistent: folded from the event stream. */
    val order: OrderState,
    /** Eventually consistent: the CQRS read model, maintained by an at-least-once consumer. */
    val projection: ProjectionView?,
    val projectionLag: Int,
)

/** One shared change signal per order stream on this node, however many clients watch it. */
class StreamTail(val changes: SharedFlow<Unit>, val job: Job)

/**
 * Facade pattern: the HTTP layer sees three verbs. Behind them sit the actor system,
 * the event store, the read model and the live-update machinery.
 */
class CheckoutFacade(
    private val app: AppContext,
    private val actors: ActorSystem,
    private val scope: CoroutineScope,
) {
    sealed interface PlaceResult {
        data class Placed(val reply: OrderReply.Accepted) : PlaceResult
        /** The actor did not answer in time; the command is durably queued and will be processed. */
        data class Pending(val orderId: String) : PlaceResult
        data class Rejected(val error: OrderError) : PlaceResult
    }

    private val tails = RefCountedMap<String, StreamTail>(
        create = { streamId ->
            val changes = MutableSharedFlow<Unit>(extraBufferCapacity = 1, onBufferOverflow = BufferOverflow.DROP_OLDEST)
            val job = scope.launch {
                app.notifications.wakeups("events", pollEvery = 2.seconds) { it == streamId }.collect { changes.emit(Unit) }
            }
            StreamTail(changes, job)
        },
        close = { _, tail -> tail.job.cancel() }, // Job.cancel(): last watcher gone → stop polling
    )

    val watchedStreams: Int get() = tails.size

    suspend fun placeOrder(order: ValidPlaceOrder, idempotencyKey: String): PlaceResult = context(app) {
        // Same customer + same key → same order id, even if the idempotency record was lost.
        val orderId = UUID.nameUUIDFromBytes("${order.customerId}:$idempotencyKey".toByteArray()).toString()
        val command = OrderCommand.Place(orderId, order.customerId, order.lines)
        val reply = actors.ask(
            actorId = orderActorId(orderId),
            messageId = "place:$orderId",
            message = AppJson.json.encodeToJsonElement(OrderCommand.serializer(), command),
            timeout = 3.seconds,
        ) ?: return@context PlaceResult.Pending(orderId)

        when (val decoded = AppJson.json.decodeFromJsonElement(OrderReply.serializer(), reply)) {
            is OrderReply.Accepted -> PlaceResult.Placed(decoded)
            is OrderReply.Rejected -> when (decoded.error) {
                // A retry of a request whose first attempt already placed the order: that's success.
                is OrderError.AlreadyPlaced -> app.db.transaction { loadOrder(orderId) }
                    ?.let { PlaceResult.Placed(OrderReply.Accepted(orderId, it.status, it.version)) }
                    ?: PlaceResult.Rejected(decoded.error)
                else -> PlaceResult.Rejected(decoded.error)
            }
            is OrderReply.Failed -> error("Order actor failed: ${decoded.error}") // a defect
        }
    }

    /** Structured concurrency: both reads run in parallel; if one fails, the other is cancelled. */
    suspend fun getOrder(orderId: String): OrderView? = parZip(
        { app.db.transaction { loadOrder(orderId) } },
        {
            app.db.transaction {
                queryOne("select status, version, updated_at::text from order_summaries where order_id = ?", orderId) {
                    ProjectionView(it.getString(1), it.getInt(2), it.getString(3))
                }
            }
        },
    ) { order, projection ->
        order?.let { OrderView(it, projection, it.version - (projection?.version ?: 0)) }
    }

    /**
     * Live event stream for one order, ending after a terminal event. Subscribing to the
     * shared change signal *before* the first read means no event can slip in between.
     */
    fun watch(orderId: String): Flow<StoredEvent> = channelFlow {
        val streamId = orderActorId(orderId)
        tails.resource(streamId).use { tail ->
            var lastVersion = 0
            tail.changes.onSubscription { emit(Unit) }.collect {
                app.db.transaction { EventStore.read(streamId, lastVersion) }.forEach { event ->
                    send(event)
                    lastVersion = event.version
                }
            }
        }
    }.transformWhile { event ->
        emit(event)
        event.type != "OrderConfirmed" && event.type != "OrderCancelled"
    }
}
