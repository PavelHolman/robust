package robust.infra

import robust.AppContext
import robust.infra.db.asSeconds
import robust.infra.db.execute
import robust.infra.db.queryOne
import java.security.MessageDigest
import kotlin.time.Duration

/**
 * Idempotency keys for HTTP commands (Stripe-style), shared by all nodes.
 *
 * The first request with a key *claims* it for [lockFor]; concurrent duplicates get
 * [Begin.InProgress]; completed ones get the stored response replayed byte-for-byte. A
 * claim whose owner crashed expires and can be taken over by a retry. Reusing a key
 * with a different body is rejected.
 */
object Idempotency {
    sealed interface Begin {
        data object Started : Begin
        data class Replay(val status: Int, val body: String) : Begin
        data object InProgress : Begin
        data object KeyReused : Begin
    }

    fun hash(body: String): String =
        MessageDigest.getInstance("SHA-256").digest(body.toByteArray()).joinToString("") { "%02x".format(it) }

    context(app: AppContext)
    suspend fun begin(scope: String, key: String, requestHash: String, lockFor: Duration): Begin = app.db.transaction {
        val claimed = queryOne(
            """
            insert into idempotency_keys (scope, key, request_hash, locked_until)
            values (?, ?, ?, now() + make_interval(secs => ?))
            on conflict (scope, key) do update set locked_until = excluded.locked_until
             where idempotency_keys.status = 'in_progress'
               and idempotency_keys.locked_until < now()
               and idempotency_keys.request_hash = excluded.request_hash
            returning 1
            """.trimIndent(),
            scope, key, requestHash, lockFor.asSeconds,
        ) { true } ?: false
        if (claimed) return@transaction Begin.Started

        queryOne(
            "select request_hash, status, response_status, response_body from idempotency_keys where scope = ? and key = ?",
            scope, key,
        ) { rs ->
            when {
                rs.getString(1) != requestHash -> Begin.KeyReused
                rs.getString(2) == "completed" -> Begin.Replay(rs.getInt(3), rs.getString(4))
                else -> Begin.InProgress
            }
        } ?: Begin.InProgress
    }

    context(app: AppContext)
    suspend fun complete(scope: String, key: String, status: Int, body: String) {
        app.db.transaction {
            execute(
                "update idempotency_keys set status = 'completed', response_status = ?, response_body = ? where scope = ? and key = ?",
                status, body, scope, key,
            )
        }
    }

    /** On a defect, forget the claim so the client's retry can run the request again. */
    context(app: AppContext)
    suspend fun abandon(scope: String, key: String) {
        app.db.transaction {
            execute("delete from idempotency_keys where scope = ? and key = ? and status = 'in_progress'", scope, key)
        }
    }
}
