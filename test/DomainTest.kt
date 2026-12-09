package robust

import arrow.core.Either
import arrow.core.NonEmptyList
import arrow.core.raise.either
import robust.domain.FieldError
import robust.domain.Money
import robust.domain.OrderCommand
import robust.domain.OrderError
import robust.domain.OrderEvent
import robust.domain.OrderLine
import robust.domain.OrderState
import robust.domain.OrderStatus
import robust.domain.PlaceOrderRequest
import robust.domain.ValidPlaceOrder
import robust.domain.decide
import robust.domain.evolve
import robust.domain.validate
import robust.infra.RefCountedMap
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue

class DomainTest {
    private val line = OrderLine("KEYBOARD", 2, Money(4_999, "EUR"))

    private fun run(state: OrderState?, command: OrderCommand): Either<OrderError, List<OrderEvent>> =
        either<OrderError, List<OrderEvent>> { context(this) { decide(state, command) } }

    private fun fold(vararg events: OrderEvent): OrderState? = events.fold(null as OrderState?) { s, e -> evolve(s, e) }

    @Test
    fun `placing computes the total and starts at version 1`() {
        val events = run(null, OrderCommand.Place("o1", "alice", listOf(line))).getOrNull()!!
        val state = fold(*events.toTypedArray())!!
        assertEquals(Money(9_998, "EUR"), state.total)
        assertEquals(OrderStatus.PLACED, state.status)
        assertEquals(1, state.version)
    }

    @Test
    fun `happy path walks the state machine`() {
        val state = fold(
            OrderEvent.Placed("o1", "alice", listOf(line), Money(9_998, "EUR")),
            OrderEvent.StockReserved,
            OrderEvent.Paid("ch_1"),
            OrderEvent.Confirmed,
        )!!
        assertEquals(OrderStatus.CONFIRMED, state.status)
        assertEquals(4, state.version)
    }

    @Test
    fun `invalid transitions are typed errors, not exceptions`() {
        val placed = fold(OrderEvent.Placed("o1", "alice", listOf(line), Money(9_998, "EUR")))
        assertIs<OrderError.InvalidTransition>(run(placed, OrderCommand.Confirm).leftOrNull())
        assertIs<OrderError.AlreadyPlaced>(run(placed, OrderCommand.Place("o1", "alice", listOf(line))).leftOrNull())
    }

    @Test
    fun `cancel is idempotent`() {
        val cancelled = fold(
            OrderEvent.Placed("o1", "alice", listOf(line), Money(9_998, "EUR")),
            OrderEvent.Cancelled("changed my mind"),
        )
        assertEquals(emptyList(), run(cancelled, OrderCommand.Cancel("again")).getOrNull())
    }

    @Test
    fun `validation accumulates every error`() {
        val request = PlaceOrderRequest(
            customerId = "x",
            currency = "BTC",
            lines = listOf(PlaceOrderRequest.LineRequest("bad sku", 0, -1)),
        )
        val errors = either<NonEmptyList<FieldError>, ValidPlaceOrder> { context(this) { request.validate() } }.leftOrNull()!!
        assertEquals(setOf("customerId", "currency", "lines[0].sku", "lines[0].quantity", "lines[0].unitPriceCents"), errors.map { it.field }.toSet())
    }

    @Test
    fun `ref counted map creates once and closes on last release`() {
        var created = 0
        var closed = 0
        val map = RefCountedMap<String, String>(create = { created++; "v-$it" }, close = { _, _ -> closed++ })
        map.acquire("a"); map.acquire("a")
        map.release("a")
        assertEquals(0, closed)
        map.release("a")
        assertEquals(1, created)
        assertEquals(1, closed)
        assertTrue(map.size == 0)
    }
}
