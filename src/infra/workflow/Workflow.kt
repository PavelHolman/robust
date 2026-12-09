package robust.infra.workflow

import arrow.core.Either
import io.opentelemetry.api.trace.SpanKind
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.supervisorScope
import kotlinx.serialization.KSerializer
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonPrimitive
import org.slf4j.LoggerFactory
import robust.AppContext
import robust.AppJson
import robust.infra.db.Tx
import robust.infra.db.asSeconds
import robust.infra.db.execute
import robust.infra.db.query
import robust.infra.db.queryOne
import robust.infra.telemetry.attrs
import kotlin.coroutines.cancellation.CancellationException
import kotlin.math.min
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/** A step either succeeds with a journaled output or fails *expectedly* (→ compensation). */
typealias StepResult = Either<String, JsonElement>

/** What a step can see: its run, and stable idempotency keys for its side effects. */
class StepContext(val runId: String, val attempt: Int, private val journal: Map<String, JsonElement>) {
    fun output(step: String): JsonElement? = journal[step]

    /** Same value on every replay, so an external call retried after a crash is deduplicated. */
    fun idempotencyKey(step: String): String = "$runId:$step"
}

class Step<I>(
    val name: String,
    val compensate: (suspend StepContext.(I) -> Unit)?,
    val action: suspend StepContext.(I) -> StepResult,
)

class WorkflowDefinition<I>(
    val name: String,
    val input: KSerializer<I>,
    val steps: List<Step<I>>,
    val onFailure: (suspend StepContext.(I, String) -> Unit)?,
) {
    init {
        require(steps.map { it.name }.toSet().size == steps.size) { "Duplicate step names in $name" }
    }
}

/** Builder pattern: a small DSL that assembles an immutable [WorkflowDefinition]. */
class WorkflowBuilder<I>(private val name: String, private val input: KSerializer<I>) {
    private val steps = mutableListOf<Step<I>>()
    private var onFailure: (suspend StepContext.(I, String) -> Unit)? = null

    fun step(
        name: String,
        compensate: (suspend StepContext.(I) -> Unit)? = null,
        action: suspend StepContext.(I) -> StepResult,
    ) {
        steps += Step(name, compensate, action)
    }

    /** Runs once, after all compensations, with the business failure reason. */
    fun onFailure(block: suspend StepContext.(I, String) -> Unit) {
        onFailure = block
    }

    fun build(): WorkflowDefinition<I> = WorkflowDefinition(name, input, steps.toList(), onFailure)
}

fun <I> workflow(name: String, input: KSerializer<I>, configure: WorkflowBuilder<I>.() -> Unit): WorkflowDefinition<I> =
    WorkflowBuilder(name, input).apply(configure).build()

private data class ClaimedRun(
    val id: String,
    val workflow: String,
    val input: JsonElement,
    val status: String,
    val attempt: Int,
    val traceparent: String?,
)

class WorkflowClaimLost(runId: String) : CancellationException("Workflow run $runId is no longer owned by this node")

/**
 * Durable workflow engine (the Restate/Temporal idea, on plain Postgres).
 *
 * - Runs are claimed with `FOR UPDATE SKIP LOCKED` + a heartbeated claim, so any node can
 *   execute any run and a run whose node died is resumed elsewhere.
 * - Each completed step is journaled; on resume, journaled steps are *replayed* from the
 *   journal instead of re-executed. Every journal write is fenced by the claim.
 * - Steps can still run more than once (crash between effect and journal write), so
 *   their side effects use [StepContext.idempotencyKey]: effectively-once.
 * - Defects (exceptions) retry the run with backoff; expected failures (`Left`) trigger
 *   saga-style compensation of completed steps in reverse order, also journaled.
 */
class WorkflowEngine(
    private val scope: CoroutineScope,
    definitions: List<WorkflowDefinition<*>>,
    private val concurrency: Int = 4,
    private val claimFor: Duration = 30.seconds,
) {
    private val log = LoggerFactory.getLogger(WorkflowEngine::class.java)
    private val definitions = definitions.associateBy { it.name }

    /** Idempotent start, inside the caller's transaction (e.g. an exactly-once consumer). */
    context(app: AppContext, tx: Tx)
    fun <I> startInTx(definition: WorkflowDefinition<I>, runId: String, input: I) {
        execute(
            """
            insert into workflow_runs (id, workflow, input, traceparent) values (?, ?, ?::jsonb, ?)
            on conflict (id) do nothing
            """.trimIndent(),
            runId, definition.name, AppJson.json.encodeToString(definition.input, input), app.telemetry.currentTraceparent(),
        )
    }

    context(app: AppContext)
    fun start(): Job = scope.launch {
        app.notifications.wakeups("workflows", pollEvery = 1.seconds).collect {
            try {
                do {
                    val batch = claim()
                    supervisorScope { batch.forEach { run -> launch { executeClaimed(run) } } }
                } while (batch.size == concurrency)
            } catch (e: Exception) {
                if (e is CancellationException) throw e
                log.warn("Workflow claim failed: {}", e.message)
            }
        }
    }

    context(app: AppContext)
    private suspend fun claim(): List<ClaimedRun> = app.db.transaction {
        query(
            """
            update workflow_runs w
               set locked_by = ?, locked_until = now() + make_interval(secs => ?),
                   attempts = w.attempts + 1, updated_at = now()
              from (select id from workflow_runs
                     where status in ('running', 'compensating') and run_at <= now()
                       and (locked_until is null or locked_until < now())
                     order by run_at limit ?
                     for update skip locked) c
             where w.id = c.id
            returning w.id, w.workflow, w.input::text, w.status, w.attempts, w.traceparent
            """.trimIndent(),
            app.config.nodeId, claimFor.asSeconds, concurrency,
        ) { ClaimedRun(it.getString(1), it.getString(2), AppJson.json.parseToJsonElement(it.getString(3)), it.getString(4), it.getInt(5), it.getString(6)) }
    }

    context(app: AppContext)
    private suspend fun executeClaimed(run: ClaimedRun) {
        val definition = definitions[run.workflow] ?: return log.error("Unknown workflow {}", run.workflow)
        val outcome = try {
            app.telemetry.span(
                "workflow ${run.workflow}",
                kind = SpanKind.CONSUMER,
                parent = app.telemetry.contextOf(run.traceparent),
                attributes = attrs("workflow.run_id" to run.id, "workflow.attempt" to run.attempt.toString()),
            ) {
                withClaimHeartbeat(run.id) { runSteps(definition, run) }
            }
        } catch (e: WorkflowClaimLost) {
            log.warn("Run {} was taken over by another node", run.id)
            "claim_lost"
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.warn("Run {} attempt {} failed, will retry: {}", run.id, run.attempt, e.toString())
            reschedule(run, e)
            "retry"
        }
        app.telemetry.workflows.add(1, attrs("workflow" to run.workflow, "outcome" to outcome))
    }

    /** Structured concurrency: the run executes while a sibling keeps its claim alive. */
    context(app: AppContext)
    private suspend fun <A> withClaimHeartbeat(runId: String, block: suspend () -> A): A = coroutineScope {
        val work = async { block() }
        val heartbeat = launch {
            while (true) {
                delay(claimFor / 3)
                val extended = app.db.transaction {
                    execute(
                        "update workflow_runs set locked_until = now() + make_interval(secs => ?) where id = ? and locked_by = ? and locked_until > now()",
                        claimFor.asSeconds, runId, app.config.nodeId,
                    ) == 1
                }
                if (!extended) {
                    work.cancel(WorkflowClaimLost(runId)) // Job.cancel(): stop work we no longer own
                    break
                }
            }
        }
        try { work.await() } finally { heartbeat.cancel() }
    }

    context(app: AppContext)
    private suspend fun <I> runSteps(definition: WorkflowDefinition<I>, run: ClaimedRun): String {
        val input = AppJson.json.decodeFromJsonElement(definition.input, run.input)
        val journal = loadJournal(run.id).toMutableMap()
        val stepContext = StepContext(run.id, run.attempt, journal)

        var compensating = run.status == "compensating"
        if (!compensating) {
            for (step in definition.steps) {
                if (step.name in journal) continue // replay: already done
                when (val result = step.action(stepContext, input)) {
                    is Either.Right -> record(run.id, step.name, result.value, journal)
                    is Either.Left -> {
                        record(run.id, "failed:${step.name}", JsonPrimitive(result.value), journal)
                        setStatus(run.id, "compensating", releaseClaim = false)
                        compensating = true
                        break
                    }
                }
            }
            if (!compensating) {
                setStatus(run.id, "completed", releaseClaim = true)
                return "completed"
            }
        }

        // Saga compensation, newest completed step first. Each compensation is journaled too.
        for (step in definition.steps.asReversed()) {
            val compensate = step.compensate ?: continue
            if (step.name !in journal || "compensated:${step.name}" in journal) continue
            compensate(stepContext, input)
            record(run.id, "compensated:${step.name}", JsonNull, journal)
        }
        val reason = journal.entries.firstOrNull { it.key.startsWith("failed:") }?.value?.jsonPrimitive?.content ?: "unknown"
        if ("on-failure" !in journal) {
            definition.onFailure?.invoke(stepContext, input, reason)
            record(run.id, "on-failure", JsonNull, journal)
        }
        setStatus(run.id, "failed", releaseClaim = true)
        return "failed"
    }

    context(app: AppContext)
    private suspend fun loadJournal(runId: String): Map<String, JsonElement> = app.db.transaction {
        query("select step, output::text from workflow_steps where run_id = ?", runId) {
            it.getString(1) to AppJson.json.parseToJsonElement(it.getString(2))
        }.toMap()
    }

    /** Fenced journal write: only the current claim holder may append. */
    context(app: AppContext)
    private suspend fun record(runId: String, step: String, output: JsonElement, journal: MutableMap<String, JsonElement>) {
        app.db.transaction {
            assertClaimed(runId)
            execute(
                "insert into workflow_steps (run_id, step, output) values (?, ?, ?::jsonb) on conflict do nothing",
                runId, step, AppJson.json.encodeToString(JsonElement.serializer(), output),
            )
        }
        journal[step] = output
    }

    context(app: AppContext)
    private suspend fun setStatus(runId: String, status: String, releaseClaim: Boolean) {
        app.db.transaction {
            assertClaimed(runId)
            execute(
                if (releaseClaim) "update workflow_runs set status = ?, locked_by = null, locked_until = null, updated_at = now() where id = ?"
                else "update workflow_runs set status = ?, updated_at = now() where id = ?",
                status, runId,
            )
        }
    }

    context(app: AppContext, tx: Tx)
    private fun assertClaimed(runId: String) {
        queryOne(
            "select 1 from workflow_runs where id = ? and locked_by = ? and locked_until > now() for update",
            runId, app.config.nodeId,
        ) { 1 } ?: throw WorkflowClaimLost(runId)
    }

    context(app: AppContext)
    private suspend fun reschedule(run: ClaimedRun, error: Exception) {
        val backoff = min(1000.0 * (1 shl min(run.attempt, 12)), 600_000.0).milliseconds
        try {
            app.db.transaction {
                execute(
                    """
                    update workflow_runs
                       set locked_by = null, locked_until = null, last_error = ?, updated_at = now(),
                           run_at = now() + make_interval(secs => ?),
                           status = case when attempts >= max_attempts then 'dead' else status end
                     where id = ? and locked_by = ?
                    """.trimIndent(),
                    error.toString().take(2000), backoff.asSeconds, run.id, app.config.nodeId,
                )
            }
        } catch (e: Exception) {
            if (e is CancellationException) throw e
            // Not fatal: the claim expires and another claim picks the run up again.
            log.warn("Could not reschedule run {}: {}", run.id, e.message)
        }
    }
}
