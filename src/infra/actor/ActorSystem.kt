package robust.infra.actor

import io.opentelemetry.api.trace.SpanKind
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.filterNotNull
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import org.slf4j.LoggerFactory
import robust.AppContext
import robust.AppJson
import robust.infra.coordination.Lease
import robust.infra.coordination.LeaseLostException
import robust.infra.coordination.assertHeld
import robust.infra.coordination.withLease
import robust.infra.db.Tx
import robust.infra.db.execute
import robust.infra.db.query
import robust.infra.db.queryOne
import robust.infra.telemetry.attrs
import java.util.concurrent.ConcurrentHashMap
import kotlin.coroutines.cancellation.CancellationException
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * An actor's behaviour. Runs inside the transaction that also marks the mailbox message
 * processed and stores the reply, so a message's effects happen exactly once even if the
 * node dies mid-way (the transaction just rolls back and the message is retried).
 */
interface ActorBehavior {
    /** Actor ids look like `<kind>:<key>`, e.g. `order:42`. */
    val kind: String

    context(app: AppContext, tx: Tx)
    fun receive(actorId: String, message: JsonElement): JsonElement
}

private data class Envelope(val id: Long, val messageId: String, val payload: JsonElement, val traceparent: String?)

/**
 * Distributed virtual actors on Postgres.
 *
 * - **Mailbox**: a table. `tell` is an idempotent insert (unique message id), so it can be
 *   sent from anywhere, including retried workflow steps.
 * - **Single activation**: an actor runs on whichever node wins its lease, and on no other
 *   node at the same time. Writes are fenced by the lease token, so even a node that
 *   *believes* it still owns the actor after a pause cannot commit.
 * - **Location transparency**: callers never know or care which node runs the actor.
 * - **Passivation**: an idle actor releases its lease, so actors spread over the cluster as
 *   load arrives, and survive any node dying.
 *
 * The only node-local state is [active], a set used to avoid redundant activation
 * attempts. It is an optimisation, not a lock: the lease is the authority.
 */
class ActorSystem(
    private val scope: CoroutineScope,
    behaviors: List<ActorBehavior>,
    private val leaseTtl: Duration = 10.seconds,
    private val idleTimeout: Duration = 3.seconds,
    private val maxAttempts: Int = 5,
) {
    private val log = LoggerFactory.getLogger(ActorSystem::class.java)
    private val behaviors = behaviors.associateBy { it.kind }
    private val active: MutableSet<String> = ConcurrentHashMap.newKeySet()

    val activeOnThisNode: Int get() = active.size

    /** Fire-and-forget. Idempotent per [messageId]. */
    context(app: AppContext)
    suspend fun tell(actorId: String, messageId: String, message: JsonElement) {
        require(actorId.substringBefore(':') in behaviors) { "No behaviour for $actorId" }
        app.db.transaction { tellInTx(actorId, messageId, message) }
        activate(actorId)
    }

    /** Send as part of a larger transaction (e.g. together with an inbox insert). */
    context(app: AppContext, tx: Tx)
    fun tellInTx(actorId: String, messageId: String, message: JsonElement) {
        execute(
            """
            insert into actor_mailbox (actor_id, message_id, payload, traceparent)
            values (?, ?, ?::jsonb, ?) on conflict (message_id) do nothing
            """.trimIndent(),
            actorId, messageId, AppJson.json.encodeToString(JsonElement.serializer(), message), app.telemetry.currentTraceparent(),
        )
    }

    /**
     * Request-reply. Returns `null` on timeout - the message is *still* durably queued and
     * will be processed; the caller just stops waiting (HTTP turns that into 202 Accepted).
     */
    context(app: AppContext)
    suspend fun ask(actorId: String, messageId: String, message: JsonElement, timeout: Duration): JsonElement? {
        tell(actorId, messageId, message)
        return withTimeoutOrNull(timeout) {
            app.notifications.wakeups("mailbox_reply", pollEvery = 200.milliseconds) { it == messageId }
                .map { readReply(messageId) }
                .filterNotNull()
                .first()
        }
    }

    context(app: AppContext)
    private suspend fun readReply(messageId: String): JsonElement? = app.db.transaction {
        queryOne(
            "select reply::text from actor_mailbox where message_id = ? and processed_at is not null",
            messageId,
        ) { rs -> rs.getString(1)?.let { AppJson.json.parseToJsonElement(it) } }
    }

    /** Dispatcher: on every node, look for actors with pending mail and try to host them. */
    context(app: AppContext)
    fun start(): Job = scope.launch {
        app.notifications.wakeups("mailbox", pollEvery = 1.seconds).collect {
            try {
                val pending = app.db.transaction {
                    query(
                        """
                        select actor_id from actor_mailbox where processed_at is null
                         group by actor_id order by min(id) limit 100
                        """.trimIndent(),
                    ) { it.getString(1) }
                }
                pending.forEach { activate(it) }
            } catch (e: Exception) {
                if (e is CancellationException) throw e
                log.warn("Actor dispatch failed: {}", e.message)
            }
        }
    }

    context(app: AppContext)
    private fun activate(actorId: String) {
        if (!active.add(actorId)) return
        scope.launch {
            try {
                withLease("actor:$actorId", leaseTtl) { lease -> runActivation(actorId, lease) }
            } catch (e: LeaseLostException) {
                log.warn("Actor {} lost its lease and was stopped", actorId)
            } catch (e: Exception) {
                if (e is CancellationException) throw e
                log.error("Actor {} crashed", actorId, e)
            } finally {
                active.remove(actorId)
            }
        }
    }

    context(app: AppContext)
    private suspend fun runActivation(actorId: String, lease: Lease) {
        val behavior = behaviors.getValue(actorId.substringBefore(':'))
        while (true) {
            val next = peek(actorId, lease)
            if (next != null) {
                if (!deliver(actorId, lease, behavior, next)) delay(500.milliseconds) // back off before retrying
                continue
            }
            // Idle: wait for new mail, or passivate.
            val woke = withTimeoutOrNull(idleTimeout) {
                app.notifications.on("mailbox").filter { it == actorId }.first()
            }
            if (woke == null && peek(actorId, lease) == null) return
        }
    }

    context(app: AppContext)
    private suspend fun peek(actorId: String, lease: Lease): Envelope? = app.db.transaction {
        lease.assertHeld()
        queryOne(
            """
            select id, message_id, payload::text, traceparent from actor_mailbox
             where actor_id = ? and processed_at is null order by id limit 1
            """.trimIndent(),
            actorId,
        ) { Envelope(it.getLong(1), it.getString(2), AppJson.json.parseToJsonElement(it.getString(3)), it.getString(4)) }
    }

    context(app: AppContext)
    private suspend fun deliver(actorId: String, lease: Lease, behavior: ActorBehavior, envelope: Envelope): Boolean {
        val outcome = try {
            app.telemetry.span(
                "actor ${behavior.kind} receive",
                kind = SpanKind.CONSUMER,
                parent = app.telemetry.contextOf(envelope.traceparent),
                attributes = attrs("actor.id" to actorId, "message.id" to envelope.messageId),
            ) {
                app.db.transaction {
                    lease.assertHeld() // fencing: a stale owner cannot commit
                    val reply = behavior.receive(actorId, envelope.payload)
                    val updated = execute(
                        "update actor_mailbox set processed_at = now(), reply = ?::jsonb where id = ? and processed_at is null",
                        AppJson.json.encodeToString(JsonElement.serializer(), reply), envelope.id,
                    )
                    check(updated == 1) { "Message ${envelope.messageId} processed twice" }
                }
            }
            "ok"
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.warn("Actor {} failed on {}: {}", actorId, envelope.messageId, e.toString())
            deadLetterIfExhausted(envelope, e)
            "error"
        }
        app.telemetry.commands.add(1, attrs("actor.kind" to behavior.kind, "outcome" to outcome))
        return outcome == "ok"
    }

    /** Poison-message handling: retry a few times, then answer with an error and move on. */
    context(app: AppContext)
    private suspend fun deadLetterIfExhausted(envelope: Envelope, error: Exception) {
        val reply = buildJsonObject {
            put("type", JsonPrimitive("Failed"))
            put("error", JsonPrimitive(error.toString().take(500)))
        }
        app.db.transaction {
            execute(
                """
                update actor_mailbox
                   set attempts = attempts + 1,
                       processed_at = case when attempts + 1 >= ? then now() end,
                       reply        = case when attempts + 1 >= ? then ?::jsonb end
                 where id = ? and processed_at is null
                """.trimIndent(),
                maxAttempts, maxAttempts, AppJson.json.encodeToString(JsonElement.serializer(), reply), envelope.id,
            )
        }
    }
}
