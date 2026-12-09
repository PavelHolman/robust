package robust.app

import arrow.core.Either
import arrow.core.raise.either
import kotlinx.serialization.json.JsonElement
import robust.AppContext
import robust.AppJson
import robust.domain.OrderCommand
import robust.domain.OrderError
import robust.domain.OrderEvent
import robust.domain.OrderEventEnvelope
import robust.domain.OrderReply
import robust.domain.OrderState
import robust.domain.decide
import robust.domain.evolve
import robust.domain.typeName
import robust.infra.actor.ActorBehavior
import robust.infra.db.Tx
import robust.infra.eventstore.EventStore
import robust.infra.messaging.Outbox

const val ORDERS_TOPIC = "orders"

fun orderActorId(orderId: String) = "order:$orderId"

/** Rebuilds an order from its event stream (event sourcing read path). */
context(tx: Tx)
fun loadOrder(orderId: String): OrderState? =
    EventStore.read(orderActorId(orderId))
        .fold(null as OrderState?) { state, stored -> evolve(state, EventStore.decode(stored, OrderEvent.serializer())) }

/**
 * The order aggregate as an actor: one activation per order across the whole cluster
 * processes its commands strictly one at a time. Per command, in one transaction:
 * load events → decide → append events → write outbox messages → reply.
 */
object OrderActor : ActorBehavior {
    override val kind = "order"

    context(app: AppContext, tx: Tx)
    override fun receive(actorId: String, message: JsonElement): JsonElement {
        val command = AppJson.json.decodeFromJsonElement(OrderCommand.serializer(), message)
        val orderId = actorId.removePrefix("order:")
        val state = loadOrder(orderId)

        val decided = either<OrderError, List<OrderEvent>> { context(this) { decide(state, command) } }
        val reply: OrderReply = when (decided) {
            is Either.Left -> OrderReply.Rejected(
                (decided.value as? OrderError.NotFound)?.copy(orderId = orderId) ?: decided.value,
            )
            is Either.Right -> {
                val events = decided.value
                val newVersion = EventStore.append(
                    streamId = actorId,
                    expectedVersion = state?.version ?: 0,
                    events = events,
                    serializer = OrderEvent.serializer(),
                    typeOf = { it.typeName() },
                )
                // Same transaction: the events and their announcements commit together.
                events.forEachIndexed { index, event ->
                    val version = newVersion - events.size + index + 1
                    Outbox.enqueue(
                        topic = ORDERS_TOPIC,
                        key = orderId,
                        messageId = "$actorId:$version",
                        payload = AppJson.json.encodeToJsonElement(OrderEventEnvelope.serializer(), OrderEventEnvelope(orderId, version, event)),
                        traceparent = app.telemetry.currentTraceparent(),
                    )
                }
                val newState = events.fold(state) { s, e -> evolve(s, e) }
                OrderReply.Accepted(orderId, newState!!.status, newVersion)
            }
        }
        return AppJson.json.encodeToJsonElement(OrderReply.serializer(), reply)
    }
}
