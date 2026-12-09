# Robust

An order-checkout service in Ktor, coroutines, Flows and Arrow, built to run as **many identical nodes**. All coordination state lives in Postgres: there are no in-process or per-node locks. Every lock, lease, semaphore, rate limit, queue claim and actor activation is decided by the database, so any node can die at any time.

## Run it

```bash
docker compose up -d                         # Postgres + Grafana LGTM (OTLP collector, Tempo, Prometheus, Loki)
PORT=8080 ./kotlin run                       # node 1
PORT=8081 ./kotlin run                       # node 2 (another terminal) — same DB, zero config
./scripts/demo.sh                            # exercises the API across both nodes
```

Grafana is at <http://localhost:3000>. Look for traces in Tempo, metrics `robust_*` in Prometheus, and logs in Loki. A single checkout trace spans HTTP → actor → outbox → queue → workflow → payment call, across nodes.

| Env var | Default | |
|---|---|---|
| `PORT` | 8080 | |
| `NODE_ID` | host:port:random | lease holder / queue claimer identity |
| `DB_URL`, `DB_USER`, `DB_PASSWORD`, `DB_POOL_SIZE` | local compose | |
| `PSP_BASE_URL` | this node | where the payment client sends charges |
| `PSP_FAILURE_RATE`, `PSP_LATENCY_MS` | 0.3, 150 | how badly the fake provider behaves |
| `OTEL_*` | OTLP → localhost:4318 | standard OpenTelemetry SDK settings |

## API

```
POST /orders                 Idempotency-Key header + JSON body → 201 Created | 202 Accepted | 409 | 422 | 429
GET  /orders/{id}            event-sourced state + CQRS projection + projection lag
GET  /orders/{id}/events     Server-Sent Events until the order is CONFIRMED or CANCELLED
GET  /admin/node             node id, actors hosted here, circuit state
POST /psp/charges            the deliberately flaky fake payment provider
```

## The flow

```
POST /orders ─► validate (schema + Raise) ─► GCRA rate limit ─► idempotency claim
   └─► ask actor "order:<id>" (mailbox row) ── withTimeoutOrNull ──► 201 or 202
          actor (single activation cluster-wide, lease + fencing):
          load events → decide → append events + outbox rows + reply   (one transaction)
outbox relay (any node, SKIP LOCKED) ─► fan-out to subscriptions (pub/sub) ─► queue_jobs
   ├─ order-workflow       exactly-once  → start durable "checkout" workflow
   ├─ order-projection     at-least-once → idempotent read-model upsert
   └─ order-notifications  at-most-once  → "e-mail"
checkout workflow (any node, journaled, heartbeated claim):
   reserve-stock → charge-payment → mark-paid → confirm
   on business failure: refund → release stock → cancel order   (saga compensation)
```

## Requirements → code

| Requirement | Where |
|---|---|
| Structured concurrency | `withLease` / `withClaimHeartbeat` (`coroutineScope` + `async` + heartbeat sibling); `supervisorScope` worker pools in `QueueConsumer` & `WorkflowEngine`; `parZip` in `CheckoutFacade.getOrder` |
| Cancellation (`Job.cancel()`) | lost lease / lost workflow claim cancels the work (`LeaseLostException`, `WorkflowClaimLost`); last SSE watcher cancels the shared poller; shutdown cancels the background scope |
| Timeouts | `withTimeoutOrNull` for actor replies (→ 202) and per-attempt PSP timeout; bounded permit wait in the payment proxy |
| Resources | `resourceScope` in `Main.kt`, `install`/`autoCloseable` in `Dependencies.kt` (reverse-order graceful shutdown); `Resource` + `use {}` for semaphore permits and `RefCountedMap` entries |
| Expected errors vs defects | `Raise`/`Either` for `OrderError`, validation, stock, declines; exceptions only for defects (→ 500 with traceId, workflow retry, actor dead-letter) |
| Retries & schedules | Arrow `Schedule` (exponential + jitter + recurs, `doWhile` transient) in the payment stack and semaphore polling; persisted backoff for queue jobs and workflow runs |
| Circuit breaker | Arrow `CircuitBreaker` in `CircuitBreakingPaymentGateway`, transitions exported as metrics |
| Rate limiting | `RateLimiter` (cluster-wide GCRA, one atomic upsert) per customer and for the PSP; `DistributedSemaphore` as a cluster-wide bulkhead; bounded `Channel` for back-pressure inside each consumer |
| Locking | leases with fencing tokens (`Leases.kt`) replace `Mutex`; `FOR SHARE` fencing checks inside transactions |
| Schema validation | kotlinx.serialization decode (shape) → `validate()` accumulating all `FieldError`s (semantics) |
| Observability | OTel SDK (autoconfigure) · Ktor server+client instrumentation · custom spans · `traceparent` persisted on outbox/queue/mailbox/workflow rows so traces survive async hops · metrics (counters, histogram, queue-depth gauge) · Logback → OTLP + trace ids in MDC |
| DI with context parameters | `AppContext` + `context(app: AppContext)` throughout; `context(tx: Tx)` makes "must run in a transaction" a compile-time rule; `context(r: Raise<E>)` for typed errors |

## Patterns → code

| Pattern | Where |
|---|---|
| Persisted queue | `PersistedQueue` — `SKIP LOCKED` claims, visibility timeout, fenced ack/nack, dead-lettering |
| Reference-counted map | `RefCountedMap` (lock-free CAS) — one shared change poller per watched order stream |
| At-most / at-least / exactly-once, idempotency | `Delivery` + `QueueConsumer.create`; inbox table; `Idempotency` (HTTP keys); idempotent tells, reservations, PSP charges keyed by `runId:step` |
| Actor model | `ActorSystem` — virtual actors, mailbox table, single activation via lease, passivation, poison-message handling |
| Durable workflows | `WorkflowEngine` — journal + replay, fenced writes, heartbeated claims, saga compensation |
| Event sourcing | `EventStore` + `decide`/`evolve` in `domain/Order.kt` |
| Transactional outbox / inbox | `Outbox.enqueue` in the actor's transaction; `OutboxRelay`; `inbox` dedupe in exactly-once consumers |
| Factory | `QueueConsumer.create`, `Telemetry.autoConfigured`, `ResourceScope.dependencies` |
| Builder | `paymentGateway { timeout(); retry(); circuitBreaker(); guarded(); traced() }`, `workflow { step(...) }` |
| Singleton | `object AppJson`, `object EventStore`; **cluster** singleton via `runAsClusterSingleton` (maintenance job) |
| Adapter | `HttpPaymentGateway` (PSP HTTP API → `PaymentGateway` port) |
| Bridge | `OutboxRelay` (abstraction) × `MessageTransport` (implementor: `PostgresQueueTransport`; a Kafka one would slot in) |
| Decorator + Delegate | `Timeout` / `Retrying` / `CircuitBreaking` / `Traced` gateways, each `PaymentGateway by inner` |
| Facade | `CheckoutFacade` |
| Proxy | `GuardedPaymentGateway` — access control via global rate limit + distributed bulkhead |
| Pub/Sub, event queue | `subscriptions` fan-out of the `orders` topic; LISTEN/NOTIFY wake-ups (`Notifications`), always backed by polling |

## Why it scales out

- **Nodes are interchangeable.** Nothing is sticky; the load balancer can send any request anywhere.
- **Every claim is a row.** `FOR UPDATE SKIP LOCKED` (queue, outbox, workflows, semaphore) means N nodes never wait on each other or double-claim.
- **Every exclusive role is a lease with a fencing token.** This covers actors, the maintenance singleton and workflow runs. A paused node that wakes up believing it still owns something is rejected at commit.
- **Every effect is idempotent or transactional.** Unique keys on events, outbox, queue jobs, inbox, mailbox, workflow runs and steps, reservations and charges.
- **Notifications are hints.** Losing a NOTIFY costs latency, never correctness.
- **Deliberately per-node:** the circuit breaker (each node's own view of the provider's health) and `RefCountedMap` (sharing a poller between local SSE clients). Neither one coordinates anything.
- **Next scaling step:** swap `PostgresQueueTransport` for a Kafka/NATS transport (Bridge) when Postgres becomes the bottleneck. The inbox already makes consumers duplicate-safe.
