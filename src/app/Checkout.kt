package robust.app

import arrow.core.Either
import arrow.core.left
import arrow.core.right
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import org.slf4j.LoggerFactory
import robust.AppContext
import robust.AppJson
import robust.domain.Money
import robust.domain.OrderCommand
import robust.domain.OrderEvent
import robust.domain.OrderEventEnvelope
import robust.domain.OrderLine
import robust.app.payment.ChargeReceipt
import robust.app.payment.ChargeRequest
import robust.app.payment.PaymentError
import robust.app.payment.PaymentGateway
import robust.app.payment.TransientPaymentFailure
import robust.infra.actor.ActorSystem
import robust.infra.db.Tx
import robust.infra.db.execute
import robust.infra.messaging.Delivery
import robust.infra.messaging.Handler
import robust.infra.messaging.QueueConsumer
import robust.infra.messaging.QueueMessage
import robust.infra.workflow.WorkflowDefinition
import robust.infra.workflow.WorkflowEngine
import robust.infra.workflow.workflow

@Serializable
data class CheckoutInput(val orderId: String, val lines: List<OrderLine>, val total: Money)

/**
 * The checkout saga as a durable workflow:
 *   reserve stock → charge payment → mark paid → confirm
 * A business failure (out of stock, declined) compensates completed steps in reverse
 * (refund, release stock) and cancels the order. A crash anywhere resumes from the
 * journal on whichever node claims the run next.
 */
fun checkoutWorkflow(app: AppContext, actors: ActorSystem, payments: PaymentGateway): WorkflowDefinition<CheckoutInput> =
    context(app) {
        workflow("checkout", CheckoutInput.serializer()) {
            step(
                "reserve-stock",
                compensate = { input -> app.db.transaction { Inventory.release(runId) } },
            ) { input ->
                app.db.transact<String, JsonElement> { Inventory.reserve(runId, input.lines); JsonNull }
                    .onRight { tellOrder(actors, input.orderId, "stock-reserved", OrderCommand.MarkStockReserved) }
            }

            step(
                "charge-payment",
                compensate = { _ -> payments.refund(idempotencyKey("charge-payment")) },
            ) { input ->
                when (val result = payments.charge(ChargeRequest(idempotencyKey("charge-payment"), input.total))) {
                    is Either.Right -> AppJson.json.encodeToJsonElement(ChargeReceipt.serializer(), result.value).right()
                    is Either.Left -> when (val error = result.value) {
                        is PaymentError.Declined -> "Payment declined: ${error.reason}".left()
                        // Not a business failure: throw, so the engine retries the run later.
                        is PaymentError.Unavailable -> throw TransientPaymentFailure("Payment unavailable: ${error.reason}")
                    }
                }
            }

            step("mark-paid") { input ->
                val receipt = AppJson.json.decodeFromJsonElement(ChargeReceipt.serializer(), output("charge-payment")!!)
                tellOrder(actors, input.orderId, "paid", OrderCommand.MarkPaid(receipt.chargeId))
                JsonNull.right()
            }

            step("confirm") { input ->
                tellOrder(actors, input.orderId, "confirm", OrderCommand.Confirm)
                JsonNull.right()
            }

            onFailure { input, reason ->
                tellOrder(actors, input.orderId, "cancel", OrderCommand.Cancel(reason))
            }
        }
    }

/** Deterministic message ids make every tell idempotent across workflow replays. */
context(app: AppContext)
private suspend fun tellOrder(actors: ActorSystem, orderId: String, suffix: String, command: OrderCommand) {
    actors.tell(
        actorId = orderActorId(orderId),
        messageId = "checkout:$orderId:$suffix",
        message = AppJson.json.encodeToJsonElement(OrderCommand.serializer(), command),
    )
}

private fun QueueMessage.envelope(): OrderEventEnvelope =
    AppJson.json.decodeFromJsonElement(OrderEventEnvelope.serializer(), payload)

/**
 * Three subscribers of the `orders` topic, one per delivery guarantee (Factory method
 * [QueueConsumer.create] picks the mechanics).
 */
fun orderConsumers(engine: WorkflowEngine, checkout: WorkflowDefinition<CheckoutInput>, app: AppContext): List<QueueConsumer> {
    val log = LoggerFactory.getLogger("robust.notifications")

    // Exactly-once: starting a workflow twice would charge twice, so dedupe via the inbox.
    val workflowStarter = object : Handler.Transactional {
        context(tx: Tx)
        override fun handle(message: QueueMessage) {
            val envelope = message.envelope()
            val placed = envelope.event as? OrderEvent.Placed ?: return
            context(app) {
                engine.startInTx(checkout, "checkout:${placed.orderId}", CheckoutInput(placed.orderId, placed.lines, placed.total))
            }
        }
    }

    // At-least-once: the projection upsert is idempotent (version guard), so duplicates are harmless.
    val projection = object : Handler.Transactional {
        context(tx: Tx)
        override fun handle(message: QueueMessage) {
            val envelope = message.envelope()
            val state = loadOrder(envelope.orderId) ?: return
            execute(
                """
                insert into order_summaries (order_id, customer_id, status, total_cents, currency, version, updated_at)
                values (?, ?, ?, ?, ?, ?, now())
                on conflict (order_id) do update
                   set status = excluded.status, version = excluded.version, updated_at = now()
                 where order_summaries.version < excluded.version
                """.trimIndent(),
                state.orderId, state.customerId, state.status.name, state.total.cents, state.total.currency, state.version,
            )
        }
    }

    // At-most-once: a lost "your order shipped" e-mail beats a duplicate one.
    val notifications = Handler.Effectful { message ->
        when (val event = message.envelope().event) {
            is OrderEvent.Confirmed, is OrderEvent.Cancelled ->
                log.info("📧 Notify customer: order {} is {}", message.envelope().orderId, event::class.simpleName)
            else -> Unit
        }
    }

    return listOf(
        QueueConsumer.create("order-workflow", Delivery.ExactlyOnce, workflowStarter),
        QueueConsumer.create("order-projection", Delivery.AtLeastOnce, projection),
        QueueConsumer.create("order-notifications", Delivery.AtMostOnce, notifications, concurrency = 2),
    )
}
