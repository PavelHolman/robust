package robust.infra.messaging

import kotlinx.serialization.json.JsonElement
import org.slf4j.LoggerFactory
import robust.AppContext
import robust.AppJson
import robust.infra.db.Tx
import robust.infra.db.execute
import robust.infra.db.query
import kotlin.time.Duration.Companion.seconds

data class OutboxMessage(
    val id: Long,
    val topic: String,
    val key: String,
    val messageId: String,
    val payload: String,
    val traceparent: String?,
)

/**
 * Transactional outbox, write side: called *inside* the same transaction that changes
 * state (here: appends events), so "state changed" and "message will be published"
 * commit or roll back together. No dual write.
 */
object Outbox {
    context(tx: Tx)
    fun enqueue(topic: String, key: String, messageId: String, payload: JsonElement, traceparent: String?) {
        execute(
            """
            insert into outbox (topic, message_key, message_id, payload, traceparent)
            values (?, ?, ?, ?::jsonb, ?) on conflict (message_id) do nothing
            """.trimIndent(),
            topic, key, messageId, AppJson.json.encodeToString(JsonElement.serializer(), payload), traceparent,
        )
    }
}

/**
 * Bridge pattern - the *implementor* side. The relay (abstraction) does not know how
 * messages travel; transports can vary independently of it.
 */
interface MessageTransport {
    /**
     * Called inside the relay's transaction. A transport that writes to the same database
     * (like [PostgresQueueTransport]) gets an atomic hand-off, i.e. exactly-once. A transport
     * to an external broker (Kafka, NATS) would publish here and get at-least-once - the
     * consumers' inbox dedupe absorbs the duplicates.
     */
    context(tx: Tx)
    fun publish(messages: List<OutboxMessage>)
}

/** Pub/Sub fan-out: one queue job per subscription of the topic, deduplicated by message id. */
object PostgresQueueTransport : MessageTransport {
    context(tx: Tx)
    override fun publish(messages: List<OutboxMessage>) {
        messages.forEach { m ->
            execute(
                """
                insert into queue_jobs (queue, message_id, payload, traceparent)
                select s.queue, ?, ?::jsonb, ? from subscriptions s where s.topic = ?
                on conflict (queue, message_id) do nothing
                """.trimIndent(),
                m.messageId, m.payload, m.traceparent, m.topic,
            )
        }
    }
}

/**
 * Bridge pattern - the *abstraction*: drains the outbox through any [MessageTransport].
 * Runs on every node; `FOR UPDATE SKIP LOCKED` hands each row to exactly one relay.
 */
class OutboxRelay(private val transport: MessageTransport, private val batchSize: Int = 100) {
    private val log = LoggerFactory.getLogger(OutboxRelay::class.java)

    context(app: AppContext)
    suspend fun relayOnce(): Int = app.db.transaction {
        val batch = query(
            """
            select id, topic, message_key, message_id, payload::text, traceparent
              from outbox where published_at is null
             order by id limit ? for update skip locked
            """.trimIndent(),
            batchSize,
        ) { OutboxMessage(it.getLong(1), it.getString(2), it.getString(3), it.getString(4), it.getString(5), it.getString(6)) }
        if (batch.isNotEmpty()) {
            transport.publish(batch)
            execute("update outbox set published_at = now() where id = any(?)", batch.map { it.id }.toTypedArray())
        }
        batch.size
    }

    context(app: AppContext)
    suspend fun run() {
        app.notifications.wakeups("outbox", pollEvery = 1.seconds).collect {
            try {
                while (relayOnce() == batchSize) { /* keep draining while full batches come back */ }
            } catch (e: Exception) {
                if (e is kotlin.coroutines.cancellation.CancellationException) throw e
                log.warn("Outbox relay failed, will retry: {}", e.message)
            }
        }
    }
}
