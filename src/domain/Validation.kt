package robust.domain

import arrow.core.NonEmptyList
import arrow.core.raise.Raise
import arrow.core.toNonEmptyListOrNull
import kotlinx.serialization.Serializable

/**
 * Wire format. kotlinx.serialization validates the *shape* (types, required fields,
 * unknown enum values) when decoding; [validate] then checks the *semantics* and
 * accumulates every problem instead of stopping at the first.
 */
@Serializable
data class PlaceOrderRequest(
    val customerId: String,
    val currency: String,
    val lines: List<LineRequest>,
) {
    @Serializable
    data class LineRequest(val sku: String, val quantity: Int, val unitPriceCents: Long)
}

@Serializable
data class FieldError(val field: String, val message: String)

/** The validated command: once you hold one, it is valid by construction. */
data class ValidPlaceOrder(val customerId: String, val lines: List<OrderLine>)

private val CUSTOMER_ID = Regex("^[a-zA-Z0-9_-]{3,64}$")
private val SKU = Regex("^[A-Z0-9-]{2,32}$")
private val CURRENCIES = setOf("EUR", "CZK", "USD")

context(r: Raise<NonEmptyList<FieldError>>)
fun PlaceOrderRequest.validate(): ValidPlaceOrder {
    val errors = buildList {
        if (!CUSTOMER_ID.matches(customerId)) add(FieldError("customerId", "must match ${CUSTOMER_ID.pattern}"))
        if (currency !in CURRENCIES) add(FieldError("currency", "must be one of $CURRENCIES"))
        if (lines.isEmpty()) add(FieldError("lines", "must not be empty"))
        if (lines.size > 50) add(FieldError("lines", "at most 50 lines"))
        if (lines.map { it.sku }.toSet().size != lines.size) add(FieldError("lines", "duplicate SKUs"))
        lines.forEachIndexed { i, line ->
            if (!SKU.matches(line.sku)) add(FieldError("lines[$i].sku", "must match ${SKU.pattern}"))
            if (line.quantity !in 1..100) add(FieldError("lines[$i].quantity", "must be between 1 and 100"))
            if (line.unitPriceCents !in 1..10_000_000) add(FieldError("lines[$i].unitPriceCents", "must be between 1 and 10000000"))
        }
    }
    errors.toNonEmptyListOrNull()?.let { r.raise(it) }
    return ValidPlaceOrder(
        customerId = customerId,
        lines = lines.map { OrderLine(it.sku, it.quantity, Money(it.unitPriceCents, currency)) },
    )
}
