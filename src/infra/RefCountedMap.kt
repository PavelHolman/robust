package robust.infra

import arrow.fx.coroutines.Resource
import arrow.fx.coroutines.resource
import java.util.concurrent.ConcurrentHashMap

/**
 * Reference-counted map: the first `acquire(key)` creates the value, later ones share
 * it, and the last `release(key)` closes it. Lock-free - every transition is a single
 * compare-and-set on an immutable entry, retried on contention.
 *
 * This is node-local *sharing* (e.g. one database poller per order stream however many
 * SSE clients watch it on this node), not coordination: nothing here decides anything
 * for other nodes.
 */
class RefCountedMap<K : Any, V : Any>(
    private val create: (K) -> V,
    private val close: (K, V) -> Unit,
) {
    // Identity equality on purpose: CAS must compare *this* entry, not an equal-looking one.
    private class Entry<V>(val value: V, val refs: Int)

    private val entries = ConcurrentHashMap<K, Entry<V>>()

    val size: Int get() = entries.size

    fun acquire(key: K): V {
        while (true) {
            val current = entries[key]
            if (current == null) {
                val created = create(key)
                if (entries.putIfAbsent(key, Entry(created, 1)) == null) return created
                close(key, created) // lost the race: discard ours, share the winner's
            } else if (entries.replace(key, current, Entry(current.value, current.refs + 1))) {
                return current.value
            }
        }
    }

    fun release(key: K) {
        while (true) {
            val current = entries[key] ?: return
            if (current.refs == 1) {
                if (entries.remove(key, current)) {
                    close(key, current.value)
                    return
                }
            } else if (entries.replace(key, current, Entry(current.value, current.refs - 1))) {
                return
            }
        }
    }

    /** `use {}`-friendly view: acquire on open, release on close - even on cancellation. */
    fun resource(key: K): Resource<V> = resource {
        install(
            acquire = { this@RefCountedMap.acquire(key) },
            release = { _, _ -> this@RefCountedMap.release(key) },
        )
    }
}
