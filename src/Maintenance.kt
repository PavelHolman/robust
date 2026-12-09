package robust

import kotlinx.coroutines.delay
import org.slf4j.LoggerFactory
import robust.infra.db.execute
import robust.infra.db.query
import kotlin.time.Duration.Companion.seconds

private val log = LoggerFactory.getLogger("robust.maintenance")

/**
 * Housekeeping that must run on exactly one node at a time (see `runAsClusterSingleton`):
 * expiring dedupe records and sampling queue depth for metrics.
 */
context(app: AppContext)
suspend fun maintenance(): Nothing {
    while (true) {
        try {
            val removed = app.db.transaction {
                execute("delete from idempotency_keys where created_at < now() - interval '24 hours'") +
                    execute("delete from inbox where processed_at < now() - interval '7 days'") +
                    execute("delete from outbox where published_at < now() - interval '1 day'") +
                    execute("delete from actor_mailbox where processed_at < now() - interval '1 day'") +
                    execute("delete from rate_limits where tat < now() - interval '1 hour'")
            }
            if (removed > 0) log.info("Maintenance removed {} expired rows", removed)

            val depths = app.db.transaction {
                query("select queue, count(*) from queue_jobs where status <> 'dead' group by queue") {
                    it.getString(1) to it.getLong(2)
                }
            }
            app.telemetry.queueDepths.clear()
            app.telemetry.queueDepths.putAll(depths)
        } catch (e: Exception) {
            if (e is kotlin.coroutines.cancellation.CancellationException) throw e
            log.warn("Maintenance failed: {}", e.message)
        }
        delay(30.seconds)
    }
}
