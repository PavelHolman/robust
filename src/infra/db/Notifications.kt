package robust.infra.db

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.conflate
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.merge
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import org.postgresql.PGConnection
import org.slf4j.LoggerFactory
import java.sql.DriverManager
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

data class Notification(val channel: String, val payload: String)

/**
 * Cross-node Pub/Sub for *wake-up hints* via Postgres LISTEN/NOTIFY.
 *
 * Every node holds one dedicated (non-pooled) connection that LISTENs on all channels
 * and fans notifications out through an in-process [SharedFlow]. NOTIFY is lossy
 * (e.g. while reconnecting), so consumers always combine it with a polling fallback:
 * see [wakeups]. Correctness never depends on a notification arriving.
 */
class Notifications(
    private val url: String,
    private val user: String,
    private val password: String,
    private val channels: List<String>,
) {
    private val log = LoggerFactory.getLogger(Notifications::class.java)
    private val bus = MutableSharedFlow<Notification>(
        extraBufferCapacity = 1024,
        onBufferOverflow = BufferOverflow.DROP_OLDEST,
    )
    val all: SharedFlow<Notification> = bus.asSharedFlow()

    fun on(channel: String): Flow<String> = all.filter { it.channel == channel }.map { it.payload }

    /**
     * Emits immediately, then on every matching notification, and at least every [pollEvery].
     * Conflated: a slow consumer sees one wake-up for a burst of notifications.
     */
    fun wakeups(channel: String, pollEvery: Duration, matches: (String) -> Boolean = { true }): Flow<Unit> =
        merge(
            flow { while (true) { emit(Unit); delay(pollEvery) } },
            on(channel).filter(matches).map { },
        ).conflate()

    fun start(scope: CoroutineScope): Job = scope.launch(Dispatchers.IO) {
        while (isActive) {
            try {
                DriverManager.getConnection(url, user, password).use { connection ->
                    connection.createStatement().use { st -> channels.forEach { st.execute("LISTEN \"$it\"") } }
                    log.info("Listening on {}", channels)
                    val pg = connection.unwrap(PGConnection::class.java)
                    while (isActive) {
                        // Blocks up to 500 ms, so cancellation is observed promptly.
                        pg.getNotifications(500)?.forEach { bus.tryEmit(Notification(it.name, it.parameter)) }
                    }
                }
            } catch (e: Exception) {
                if (!isActive) break
                log.warn("LISTEN connection lost, reconnecting: {}", e.message)
                delay(2.seconds)
            }
        }
    }
}
