package robust.infra.coordination

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import robust.AppContext
import robust.infra.db.Tx
import robust.infra.db.asSeconds
import robust.infra.db.execute
import robust.infra.db.queryOne
import kotlin.coroutines.cancellation.CancellationException
import kotlin.time.Duration

/**
 * A time-bounded, cluster-wide exclusive claim on [name] - the distributed replacement
 * for `Mutex`. The [token] is a *fencing token*: it strictly increases on every
 * acquisition, so a node that lost its lease (GC pause, partition) can be detected and
 * its writes rejected - see [assertHeld].
 */
data class Lease(val name: String, val holder: String, val token: Long, val ttl: Duration)

/** Thrown into the protected work when the lease could not be renewed. It *cancels* the work. */
class LeaseLostException(name: String) : CancellationException("Lease '$name' lost")

private val log = LoggerFactory.getLogger("robust.Leases")

context(app: AppContext)
suspend fun tryAcquireLease(name: String, ttl: Duration): Lease? = app.db.transaction {
    queryOne(
        """
        insert into leases (name, holder, fencing_token, expires_at)
        values (?, ?, nextval('fencing_tokens'), now() + make_interval(secs => ?))
        on conflict (name) do update
           set holder = excluded.holder, fencing_token = excluded.fencing_token, expires_at = excluded.expires_at
         where leases.expires_at < now()
        returning fencing_token
        """.trimIndent(),
        name, app.config.nodeId, ttl.asSeconds,
    ) { it.getLong(1) }
}?.let { Lease(name, app.config.nodeId, it, ttl) }

context(app: AppContext)
suspend fun renewLease(lease: Lease): Boolean = app.db.transaction {
    execute(
        """
        update leases set expires_at = now() + make_interval(secs => ?)
         where name = ? and holder = ? and fencing_token = ? and expires_at > now()
        """.trimIndent(),
        lease.ttl.asSeconds, lease.name, lease.holder, lease.token,
    ) == 1
}

context(app: AppContext)
suspend fun releaseLease(lease: Lease) {
    app.db.transaction {
        execute(
            "update leases set expires_at = now() - interval '1 millisecond' where name = ? and holder = ? and fencing_token = ?",
            lease.name, lease.holder, lease.token,
        )
    }
}

/**
 * Fencing check inside a transaction. `FOR SHARE` also blocks a competing acquisition
 * until this transaction ends, so the lease cannot change hands mid-write.
 */
context(tx: Tx)
fun Lease.assertHeld() {
    queryOne(
        "select 1 from leases where name = ? and fencing_token = ? and expires_at > now() for share",
        name, token,
    ) { it.getInt(1) } ?: throw LeaseLostException(name)
}

/**
 * Distributed mutex with structured concurrency:
 * - returns `null` immediately if another node holds [name];
 * - otherwise runs [block] while a sibling coroutine heartbeats the lease;
 * - if a heartbeat fails, the work is cancelled with `Job.cancel()` - it must not
 *   continue believing it is exclusive;
 * - the lease is released even on cancellation (`NonCancellable`).
 */
context(app: AppContext)
suspend fun <A> withLease(name: String, ttl: Duration, block: suspend CoroutineScope.(Lease) -> A): A? {
    val lease = tryAcquireLease(name, ttl) ?: return null
    try {
        return coroutineScope {
            val work = async { block(lease) }
            val heartbeat = launch {
                while (true) {
                    delay(ttl / 3)
                    val renewed = runCatching { renewLease(lease) }.getOrElse { e ->
                        if (e is CancellationException) throw e
                        log.warn("Lease {} renewal failed: {}", name, e.message)
                        false
                    }
                    if (!renewed) {
                        work.cancel(LeaseLostException(name))
                        break
                    }
                }
            }
            try { work.await() } finally { heartbeat.cancel() }
        }
    } finally {
        withContext(NonCancellable) { runCatching { releaseLease(lease) } }
    }
}

/**
 * Cluster singleton: exactly one node at a time runs [block]; the others keep trying,
 * so the role fails over within roughly one TTL when the holder dies.
 */
context(app: AppContext)
suspend fun runAsClusterSingleton(name: String, ttl: Duration, block: suspend CoroutineScope.(Lease) -> Unit): Nothing {
    while (true) {
        try {
            withLease("singleton:$name", ttl) { lease ->
                log.info("{} is now the '{}' singleton (token {})", app.config.nodeId, name, lease.token)
                block(lease)
            }
        } catch (e: LeaseLostException) {
            log.warn("Lost singleton '{}', standing by", name)
        }
        delay(ttl / 2)
    }
}
