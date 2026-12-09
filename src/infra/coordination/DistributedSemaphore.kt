package robust.infra.coordination

import arrow.fx.coroutines.Resource
import arrow.fx.coroutines.resource
import arrow.fx.coroutines.use
import arrow.resilience.Schedule
import arrow.resilience.retry
import robust.AppContext
import robust.infra.db.asSeconds
import robust.infra.db.execute
import robust.infra.db.queryOne
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds

/**
 * Cluster-wide counting semaphore (bulkhead) - the distributed replacement for
 * `kotlinx.coroutines.sync.Semaphore`. Permits are rows; acquiring one claims a free
 * row with `FOR UPDATE SKIP LOCKED`, so concurrent acquirers on different nodes never
 * block each other or double-claim. Permits carry a TTL, so a crashed holder cannot
 * leak them forever.
 */
class DistributedSemaphore(
    val name: String,
    val permits: Int,
    private val ttl: Duration,
) {
    private object NoPermitAvailable : RuntimeException(null, null, false, false)

    /** Idempotent: every node can call it on start-up. Also shrinks the pool if [permits] went down. */
    context(app: AppContext)
    suspend fun ensureSlots() {
        app.db.transaction {
            execute(
                "insert into semaphore_permits (name, slot) select ?, g from generate_series(1, ?) g on conflict do nothing",
                name, permits,
            )
            execute("delete from semaphore_permits where name = ? and slot > ?", name, permits)
        }
    }

    context(app: AppContext)
    suspend fun tryAcquire(): Int? = app.db.transaction {
        queryOne(
            """
            update semaphore_permits p
               set holder = ?, expires_at = now() + make_interval(secs => ?)
              from (select name, slot from semaphore_permits
                     where name = ? and (holder is null or expires_at < now())
                     order by slot limit 1
                     for update skip locked) free
             where p.name = free.name and p.slot = free.slot
            returning p.slot
            """.trimIndent(),
            app.config.nodeId, ttl.asSeconds, name,
        ) { it.getInt(1) }
    }

    context(app: AppContext)
    suspend fun release(slot: Int) {
        app.db.transaction {
            execute(
                "update semaphore_permits set holder = null, expires_at = null where name = ? and slot = ? and holder = ?",
                name, slot, app.config.nodeId,
            )
        }
    }

    /** Waits for a permit, polling with a jittered [Schedule]. Bound it with `withTimeout`. */
    context(app: AppContext)
    suspend fun acquire(): Int =
        Schedule.spaced<Throwable>(25.milliseconds).jittered()
            .doWhile { e, _ -> e is NoPermitAvailable }
            .retry { tryAcquire() ?: throw NoPermitAvailable }

    /** A permit as an Arrow [Resource]: release is guaranteed, even on cancellation. */
    context(app: AppContext)
    fun permit(): Resource<Int> = resource {
        install(
            acquire = { this@DistributedSemaphore.acquire() },
            release = { slot, _ -> this@DistributedSemaphore.release(slot) },
        )
    }

    context(app: AppContext)
    suspend fun <A> withPermit(block: suspend () -> A): A = permit().use { block() }
}
