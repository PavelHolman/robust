package robust.app

import arrow.core.raise.Raise
import robust.domain.OrderLine
import robust.infra.db.Tx
import robust.infra.db.execute
import robust.infra.db.queryOne

/**
 * Stock reservations. Idempotent per reservation id, so a replayed workflow step cannot
 * reserve twice, and a replayed compensation cannot release twice.
 */
object Inventory {
    context(tx: Tx, r: Raise<String>)
    fun reserve(reservationPrefix: String, lines: List<OrderLine>) {
        // Sorted SKU order: concurrent reservations lock rows in the same order → no deadlocks.
        lines.sortedBy { it.sku }.forEach { line ->
            val reservationId = "$reservationPrefix:${line.sku}"
            val alreadyReserved = queryOne(
                "select 1 from inventory_reservations where reservation_id = ?", reservationId,
            ) { true } ?: false
            if (!alreadyReserved) {
                val taken = execute(
                    "update inventory set available = available - ? where sku = ? and available >= ?",
                    line.quantity, line.sku, line.quantity,
                )
                // Raising rolls back every line reserved so far in this transaction.
                if (taken != 1) r.raise("Out of stock or unknown SKU: ${line.sku}")
                execute(
                    "insert into inventory_reservations (reservation_id, sku, quantity) values (?, ?, ?)",
                    reservationId, line.sku, line.quantity,
                )
            }
        }
    }

    context(tx: Tx)
    fun release(reservationPrefix: String) {
        execute(
            """
            with released as (
                update inventory_reservations set released = true
                 where reservation_id like ? and not released
                returning sku, quantity
            )
            update inventory i set available = i.available + r.quantity from released r where i.sku = r.sku
            """.trimIndent(),
            "$reservationPrefix:%",
        )
    }
}
