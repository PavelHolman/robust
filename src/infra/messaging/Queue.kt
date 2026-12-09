package robust.infra.messaging

import io.opentelemetry.api.trace.SpanKind
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import kotlinx.coroutines.supervisorScope
import kotlinx.serialization.json.JsonElement
import org.slf4j.LoggerFactory
import robust.AppContext
import robust.AppJson
import robust.infra.db.Tx
import robust.infra.db.asSeconds
import robust.infra.db.execute
import robust.infra.db.query
import robust.infra.telemetry.attrs
import kotlin.coroutines.cancellation.CancellationException
import kotlin.math.min
import kotlin.random.Random
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource

data class QueueMessage(
    val id: Long,
    val queue: String,
    val messageId: String,
    val payload: JsonElement,
    val traceparent: String?,
    val attempt: Int,
    val maxAttempts: Int,
)

/** The claim on a job expired and another node may have it now: undo everything. */
class ClaimLostException(id: Long) : IllegalStateException("Claim on job $id was lost")

/**
 * Persisted queue (Event Queue pattern) on Postgres.
 *
 * - claim: `FOR UPDATE SKIP LOCKED` + visibility timeout, so N nodes pull disjoint jobs
 *   and a job held by a crashed node becomes visible again when its claim expires;
 * - ack/nack are *fenced* by `locked_by`, so a node whose claim expired cannot ack a job
 *   that someone else is processing now.
 */
object PersistedQueue {
    context(app: AppContext)
    suspend fun claim(queue: String, max: Int, visibility: Duration): List<QueueMessage> = app.db.transaction {
        query(
            """
            update queue_jobs q
               set status = 'running', attempts = q.attempts + 1,
                   locked_by = ?, locked_until = now() + make_interval(secs => ?)
              from (select id from queue_jobs
                     where queue = ?
                       and ((status = 'ready' and run_at <= now()) or (status = 'running' and locked_until < now()))
                     order by id limit ?
                     for update skip locked) c
             where q.id = c.id
            returning q.id, q.queue, q.message_id, q.payload::text, q.traceparent, q.attempts, q.max_attempts
            """.trimIndent(),
            app.config.nodeId, visibility.asSeconds, queue, max,
        ) { rs ->
            QueueMessage(
                id = rs.getLong(1), queue = rs.getString(2), messageId = rs.getString(3),
                payload = AppJson.json.parseToJsonElement(rs.getString(4)), traceparent = rs.getString(5),
                attempt = rs.getInt(6), maxAttempts = rs.getInt(7),
            )
        }.sortedBy { it.id }
    }

    /** Ack as part of a larger transaction - the basis of exactly-once processing. */
    context(app: AppContext, tx: Tx)
    fun ackInTx(message: QueueMessage) {
        val deleted = execute(
            "delete from queue_jobs where id = ? and locked_by = ? and locked_until > now()",
            message.id, app.config.nodeId,
        )
        if (deleted != 1) throw ClaimLostException(message.id)
    }

    context(app: AppContext)
    suspend fun ack(message: QueueMessage) {
        app.db.transaction { ackInTx(message) }
    }

    /** Retry later with exponential backoff + jitter, or dead-letter after max attempts. */
    context(app: AppContext)
    suspend fun nack(message: QueueMessage, error: String) {
        val backoff = min(500.0 * (1 shl min(message.attempt, 16)), 300_000.0) * Random.nextDouble(0.5, 1.0)
        app.db.transaction {
            execute(
                """
                update queue_jobs
                   set status = case when attempts >= max_attempts then 'dead' else 'ready' end,
                       run_at = now() + make_interval(secs => ?), locked_by = null, locked_until = null, last_error = ?
                 where id = ? and locked_by = ?
                """.trimIndent(),
                backoff.milliseconds.asSeconds, error.take(2000), message.id, app.config.nodeId,
            )
        }
    }
}

/** Delivery guarantees offered by [QueueConsumer]. */
enum class Delivery {
    /** Ack first, then handle: a crash loses the message, but it is never handled twice. */
    AtMostOnce,

    /** Handle, then ack: a crash re-delivers, so the handler must be idempotent. */
    AtLeastOnce,

    /** At-least-once delivery + inbox dedupe + ack in one transaction with the handler's writes. */
    ExactlyOnce,
}

sealed interface Handler {
    /** Side effects outside the database (e-mail, HTTP). Used with AtMostOnce / AtLeastOnce. */
    fun interface Effectful : Handler {
        suspend fun handle(message: QueueMessage)
    }

    /** Database-only effects, run inside the consumer's transaction. Required for ExactlyOnce. */
    interface Transactional : Handler {
        context(tx: Tx)
        fun handle(message: QueueMessage)
    }
}

/**
 * A queue consumer: a claimer feeds a bounded [Channel] (back-pressure) that a fixed pool
 * of workers drains. Workers run under `supervisorScope`, so one failing message never
 * takes down its siblings. Built only through [QueueConsumer.create] (Factory).
 */
class QueueConsumer private constructor(
    val queue: String,
    val delivery: Delivery,
    private val handler: Handler,
    private val concurrency: Int,
    private val visibility: Duration,
) {
    private val log = LoggerFactory.getLogger("robust.consumer.$queue")

    companion object {
        /** Factory: validates that the handler type can honour the requested guarantee. */
        fun create(
            queue: String,
            delivery: Delivery,
            handler: Handler,
            concurrency: Int = 8,
            visibility: Duration = 30.seconds,
        ): QueueConsumer {
            require(delivery != Delivery.ExactlyOnce || handler is Handler.Transactional) {
                "Exactly-once needs a transactional handler: effects outside the database cannot be rolled back"
            }
            return QueueConsumer(queue, delivery, handler, concurrency, visibility)
        }
    }

    context(app: AppContext)
    fun start(scope: CoroutineScope): Job = scope.launch {
        val inbox = Channel<QueueMessage>(capacity = concurrency)
        supervisorScope {
            repeat(concurrency) {
                launch { for (message in inbox) process(message) }
            }
            app.notifications.wakeups("queue", pollEvery = 1.seconds) { it == queue }.collect {
                try {
                    do {
                        val batch = PersistedQueue.claim(queue, concurrency, visibility)
                        batch.forEach { inbox.send(it) } // suspends while workers are busy
                    } while (batch.size == concurrency)
                } catch (e: Exception) {
                    if (e is CancellationException) throw e
                    log.warn("Claim failed, will retry: {}", e.message)
                }
            }
        }
    }

    context(app: AppContext)
    private suspend fun process(message: QueueMessage) {
        val started = TimeSource.Monotonic.markNow()
        val outcome = try {
            app.telemetry.span(
                "consume $queue",
                kind = SpanKind.CONSUMER,
                parent = app.telemetry.contextOf(message.traceparent),
                attributes = attrs("messaging.destination.name" to queue, "messaging.message.id" to message.messageId),
            ) { deliver(message) }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.warn("Message {} failed (attempt {}/{}): {}", message.messageId, message.attempt, message.maxAttempts, e.toString())
            if (delivery != Delivery.AtMostOnce) {
                try {
                    PersistedQueue.nack(message, e.toString())
                } catch (nackError: Exception) {
                    if (nackError is CancellationException) throw nackError
                    // Not fatal: the claim expires and the job becomes visible again anyway.
                    log.warn("Could not nack {}: {}", message.messageId, nackError.message)
                }
            }
            "error"
        }
        app.telemetry.jobs.add(1, attrs("queue" to queue, "delivery" to delivery.name, "outcome" to outcome))
        app.telemetry.jobDuration.record(started.elapsedNow().inWholeMilliseconds.toDouble(), attrs("queue" to queue))
    }

    context(app: AppContext)
    private suspend fun deliver(message: QueueMessage): String = when (delivery) {
        Delivery.AtMostOnce -> {
            PersistedQueue.ack(message)
            try {
                when (handler) {
                    is Handler.Effectful -> handler.handle(message)
                    is Handler.Transactional -> app.db.transaction { handler.handle(message) }
                }
                "ok"
            } catch (e: Exception) {
                if (e is CancellationException) throw e
                log.warn("At-most-once message {} dropped: {}", message.messageId, e.message)
                "dropped"
            }
        }

        Delivery.AtLeastOnce -> {
            when (handler) {
                is Handler.Effectful -> handler.handle(message)
                is Handler.Transactional -> app.db.transaction { handler.handle(message) }
            }
            PersistedQueue.ack(message)
            "ok"
        }

        Delivery.ExactlyOnce -> app.db.transaction {
            val firstTime = execute(
                "insert into inbox (consumer, message_id) values (?, ?) on conflict do nothing",
                queue, message.messageId,
            ) == 1
            if (firstTime) (handler as Handler.Transactional).handle(message)
            PersistedQueue.ackInTx(message) // throws ClaimLostException → whole tx rolls back
            if (firstTime) "ok" else "duplicate"
        }
    }
}
