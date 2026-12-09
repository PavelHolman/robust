package robust.infra.coordination

import robust.AppContext
import robust.infra.db.asSeconds
import robust.infra.db.queryOne
import robust.infra.telemetry.attrs
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds

/**
 * Cluster-wide rate limiting with GCRA (Generic Cell Rate Algorithm), one row per key.
 *
 * The whole decision is a single atomic upsert: the row lock taken by
 * `INSERT … ON CONFLICT DO UPDATE` serialises concurrent requests for the same key
 * across all nodes, and the `WHERE` clause refuses the update when the request
 * would exceed the burst. No read-modify-write race, no in-process state.
 */
object RateLimiter {
    sealed interface Decision {
        data object Allowed : Decision
        data class Denied(val retryAfter: Duration) : Decision
    }

    /** Allows [limit] requests per [period], with bursts of up to [burst]. */
    context(app: AppContext)
    suspend fun acquire(key: String, limit: Int, period: Duration, burst: Int = limit): Decision {
        val emission = period / limit          // T: one request "costs" this much time
        val tolerance = emission * burst       // how far ahead of now the TAT may run
        val decision = app.db.transaction {
            val allowed = queryOne(
                """
                insert into rate_limits as r (key, tat) values (?, now() + make_interval(secs => ?))
                on conflict (key) do update
                   set tat = greatest(r.tat, now()) + make_interval(secs => ?)
                 where greatest(r.tat, now()) + make_interval(secs => ?) - now() <= make_interval(secs => ?)
                returning 1
                """.trimIndent(),
                key, emission.asSeconds, emission.asSeconds, emission.asSeconds, tolerance.asSeconds,
            ) { true } ?: false
            if (allowed) Decision.Allowed
            else {
                val waitMs = queryOne(
                    "select greatest(0, extract(epoch from (tat + make_interval(secs => ?) - now())) * 1000)::bigint from rate_limits where key = ?",
                    (emission - tolerance).asSeconds, key,
                ) { it.getLong(1) } ?: 0L
                Decision.Denied(waitMs.milliseconds)
            }
        }
        app.telemetry.rateLimit.add(
            1,
            attrs("key.prefix" to key.substringBefore(':'), "decision" to if (decision is Decision.Allowed) "allowed" else "denied"),
        )
        return decision
    }
}
