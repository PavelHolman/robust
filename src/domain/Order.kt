package robust.domain

import arrow.core.raise.Raise
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

@Serializable
data class Money(val cents: Long, val currency: String) {
    operator fun plus(other: Money): Money {
        require(currency == other.currency) { "Currency mismatch: $currency vs ${other.currency}" }
        return Money(cents + other.cents, currency)
    }

    operator fun times(quantity: Int): Money = Money(cents * quantity, currency)
}

@Serializable
data class OrderLine(val sku: String, val quantity: Int, val unitPrice: Money)

@Serializable
enum class OrderStatus { PLACED, STOCK_RESERVED, PAID, CONFIRMED, CANCELLED }

// ───────────────────────────── Commands (actor messages) ─────────────────────────────

@Serializable
sealed interface OrderCommand {
    @Serializable @SerialName("Place")
    data class Place(val orderId: String, val customerId: String, val lines: List<OrderLine>) : OrderCommand

    @Serializable @SerialName("MarkStockReserved")
    data object MarkStockReserved : OrderCommand

    @Serializable @SerialName("MarkPaid")
    data class MarkPaid(val chargeId: String) : OrderCommand

    @Serializable @SerialName("Confirm")
    data object Confirm : OrderCommand

    @Serializable @SerialName("Cancel")
    data class Cancel(val reason: String) : OrderCommand
}

// ───────────────────────────── Events (the source of truth) ─────────────────────────────

@Serializable
sealed interface OrderEvent {
    @Serializable @SerialName("OrderPlaced")
    data class Placed(val orderId: String, val customerId: String, val lines: List<OrderLine>, val total: Money) : OrderEvent

    @Serializable @SerialName("StockReserved")
    data object StockReserved : OrderEvent

    @Serializable @SerialName("PaymentCaptured")
    data class Paid(val chargeId: String) : OrderEvent

    @Serializable @SerialName("OrderConfirmed")
    data object Confirmed : OrderEvent

    @Serializable @SerialName("OrderCancelled")
    data class Cancelled(val reason: String) : OrderEvent
}

fun OrderEvent.typeName(): String = when (this) {
    is OrderEvent.Placed -> "OrderPlaced"
    OrderEvent.StockReserved -> "StockReserved"
    is OrderEvent.Paid -> "PaymentCaptured"
    OrderEvent.Confirmed -> "OrderConfirmed"
    is OrderEvent.Cancelled -> "OrderCancelled"
}

// ───────────────────────────── Expected errors ─────────────────────────────

/** Expected, typed domain errors - modelled as values, never thrown. */
@Serializable
sealed interface OrderError {
    @Serializable @SerialName("AlreadyPlaced")
    data class AlreadyPlaced(val orderId: String) : OrderError

    @Serializable @SerialName("NotFound")
    data class NotFound(val orderId: String) : OrderError

    @Serializable @SerialName("InvalidTransition")
    data class InvalidTransition(val from: OrderStatus, val command: String) : OrderError
}

// ───────────────────────────── State & behaviour ─────────────────────────────

@Serializable
data class OrderState(
    val orderId: String,
    val customerId: String,
    val lines: List<OrderLine>,
    val total: Money,
    val status: OrderStatus,
    val chargeId: String? = null,
    val cancelReason: String? = null,
    val version: Int = 0,
)

/** Pure state transition. Folding all events through it rebuilds the aggregate. */
fun evolve(state: OrderState?, event: OrderEvent): OrderState? = when (event) {
    is OrderEvent.Placed -> OrderState(event.orderId, event.customerId, event.lines, event.total, OrderStatus.PLACED)
    OrderEvent.StockReserved -> state?.copy(status = OrderStatus.STOCK_RESERVED)
    is OrderEvent.Paid -> state?.copy(status = OrderStatus.PAID, chargeId = event.chargeId)
    OrderEvent.Confirmed -> state?.copy(status = OrderStatus.CONFIRMED)
    is OrderEvent.Cancelled -> state?.copy(status = OrderStatus.CANCELLED, cancelReason = event.reason)
}?.let { it.copy(version = (state?.version ?: 0) + 1) }

/** Pure decision: validates a command against the current state and emits events or raises. */
context(r: Raise<OrderError>)
fun decide(state: OrderState?, command: OrderCommand): List<OrderEvent> {
    if (command is OrderCommand.Place) {
        if (state != null) r.raise(OrderError.AlreadyPlaced(state.orderId))
        val total = command.lines.map { it.unitPrice * it.quantity }.reduce(Money::plus)
        return listOf(OrderEvent.Placed(command.orderId, command.customerId, command.lines, total))
    }
    val current = state ?: r.raise(OrderError.NotFound("?"))
    fun invalid(): Nothing = r.raise(OrderError.InvalidTransition(current.status, command::class.simpleName.orEmpty()))
    return when (command) {
        is OrderCommand.Place -> error("handled above")
        OrderCommand.MarkStockReserved ->
            if (current.status == OrderStatus.PLACED) listOf(OrderEvent.StockReserved) else invalid()
        is OrderCommand.MarkPaid ->
            if (current.status == OrderStatus.STOCK_RESERVED) listOf(OrderEvent.Paid(command.chargeId)) else invalid()
        OrderCommand.Confirm ->
            if (current.status == OrderStatus.PAID) listOf(OrderEvent.Confirmed) else invalid()
        is OrderCommand.Cancel -> when (current.status) {
            OrderStatus.CANCELLED -> emptyList() // idempotent
            OrderStatus.CONFIRMED -> invalid()
            else -> listOf(OrderEvent.Cancelled(command.reason))
        }
    }
}

/** Reply sent back through the actor mailbox. */
@Serializable
sealed interface OrderReply {
    @Serializable @SerialName("Accepted")
    data class Accepted(val orderId: String, val status: OrderStatus, val version: Int) : OrderReply

    @Serializable @SerialName("Rejected")
    data class Rejected(val error: OrderError) : OrderReply

    /** Written by the actor runtime itself when a message is dead-lettered. */
    @Serializable @SerialName("Failed")
    data class Failed(val error: String) : OrderReply
}

/** Message published on the `orders` topic for every event. */
@Serializable
data class OrderEventEnvelope(val orderId: String, val version: Int, val event: OrderEvent)
