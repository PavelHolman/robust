-- Robust: every piece of coordination state lives here, so any number of nodes can run.
-- Nothing below relies on in-process locks: claims use FOR UPDATE SKIP LOCKED,
-- exclusivity uses leases with fencing tokens, dedupe uses unique constraints.

-- ───────────────────────────── Event sourcing ─────────────────────────────
create table events (
    global_position bigserial   primary key,
    stream_id       text        not null,
    version         int         not null,
    type            text        not null,
    payload         jsonb       not null,
    metadata        jsonb       not null default '{}'::jsonb,
    recorded_at     timestamptz not null default now(),
    -- Optimistic concurrency: two writers can never both append version N.
    unique (stream_id, version)
);

-- ───────────────────────── Transactional outbox / inbox ─────────────────────
create table outbox (
    id           bigserial   primary key,
    topic        text        not null,
    message_key  text        not null,
    message_id   text        not null unique,
    payload      jsonb       not null,
    traceparent  text,
    created_at   timestamptz not null default now(),
    published_at timestamptz
);
create index outbox_unpublished on outbox (id) where published_at is null;

-- Exactly-once processing = at-least-once delivery + this dedupe table,
-- written in the same transaction as the handler's side effects.
create table inbox (
    consumer     text        not null,
    message_id   text        not null,
    processed_at timestamptz not null default now(),
    primary key (consumer, message_id)
);

-- ───────────────────────── Pub/Sub + persisted queue ────────────────────────
create table subscriptions (
    topic text not null,
    queue text not null,
    primary key (topic, queue)
);

create table queue_jobs (
    id           bigserial   primary key,
    queue        text        not null,
    message_id   text        not null,
    payload      jsonb       not null,
    traceparent  text,
    status       text        not null default 'ready' check (status in ('ready', 'running', 'dead')),
    attempts     int         not null default 0,
    max_attempts int         not null default 8,
    run_at       timestamptz not null default now(),
    locked_by    text,
    locked_until timestamptz,
    last_error   text,
    created_at   timestamptz not null default now(),
    -- Enqueue is idempotent per (queue, message): a relay retry cannot duplicate a job.
    unique (queue, message_id)
);
create index queue_jobs_ready   on queue_jobs (queue, run_at)       where status = 'ready';
create index queue_jobs_running on queue_jobs (queue, locked_until) where status = 'running';

-- ───────────────────────────── Idempotency keys ─────────────────────────────
create table idempotency_keys (
    scope           text        not null,
    key             text        not null,
    request_hash    text        not null,
    status          text        not null default 'in_progress' check (status in ('in_progress', 'completed')),
    response_status int,
    response_body   text,
    locked_until    timestamptz not null,
    created_at      timestamptz not null default now(),
    primary key (scope, key)
);

-- ─────────────────────── Leases (distributed mutex) ─────────────────────────
-- Fencing tokens come from one global sequence, so they only ever grow.
create sequence fencing_tokens;
create table leases (
    name          text        primary key,
    holder        text        not null,
    fencing_token bigint      not null,
    expires_at    timestamptz not null
);

-- ─────────────────────── Distributed semaphore (bulkhead) ───────────────────
create table semaphore_permits (
    name       text not null,
    slot       int  not null,
    holder     text,
    expires_at timestamptz,
    primary key (name, slot)
);

-- ─────────────────────── Distributed rate limiter (GCRA) ────────────────────
create table rate_limits (
    key text        primary key,
    tat timestamptz not null -- theoretical arrival time
);

-- ─────────────────────────── Actor mailboxes ────────────────────────────────
create table actor_mailbox (
    id           bigserial   primary key,
    actor_id     text        not null,
    message_id   text        not null unique,
    payload      jsonb       not null,
    traceparent  text,
    enqueued_at  timestamptz not null default now(),
    attempts     int         not null default 0,
    processed_at timestamptz,
    reply        jsonb
);
create index actor_mailbox_pending on actor_mailbox (actor_id, id) where processed_at is null;

-- ─────────────────────────── Durable workflows ──────────────────────────────
create table workflow_runs (
    id           text        primary key,
    workflow     text        not null,
    input        jsonb       not null,
    status       text        not null default 'running'
                 check (status in ('running', 'compensating', 'completed', 'failed', 'dead')),
    attempts     int         not null default 0,
    max_attempts int         not null default 10,
    run_at       timestamptz not null default now(),
    locked_by    text,
    locked_until timestamptz,
    last_error   text,
    traceparent  text,
    created_at   timestamptz not null default now(),
    updated_at   timestamptz not null default now()
);
create index workflow_runs_due on workflow_runs (run_at) where status in ('running', 'compensating');

-- Journal: a step that is recorded here is never executed again on replay.
create table workflow_steps (
    run_id       text        not null references workflow_runs (id),
    step         text        not null,
    output       jsonb       not null,
    completed_at timestamptz not null default now(),
    primary key (run_id, step)
);

-- ─────────────────────────── Domain tables ──────────────────────────────────
create table order_summaries ( -- read model (CQRS projection)
    order_id    text        primary key,
    customer_id text        not null,
    status      text        not null,
    total_cents bigint      not null,
    currency    text        not null,
    version     int         not null,
    updated_at  timestamptz not null default now()
);

create table inventory (
    sku       text primary key,
    available int  not null check (available >= 0)
);
create table inventory_reservations (
    reservation_id text    primary key,
    sku            text    not null references inventory (sku),
    quantity       int     not null,
    released       boolean not null default false
);

-- The fake payment provider's own ledger, keyed by the caller's idempotency key.
create table psp_charges (
    idempotency_key text        primary key,
    amount_cents    bigint      not null,
    currency        text        not null,
    refunded        boolean     not null default false,
    created_at      timestamptz not null default now()
);

-- ─────────────────────────── Wake-up notifications ──────────────────────────
-- NOTIFY is only a hint (lossy, delivered on commit). Every consumer also polls,
-- so a missed notification costs latency, never correctness.
create function notify_channel() returns trigger language plpgsql as $$
begin
    perform pg_notify(tg_argv[0], coalesce(to_jsonb(new) ->> tg_argv[1], ''));
    return new;
end $$;

create trigger queue_jobs_notify    after insert on queue_jobs    for each row execute function notify_channel('queue', 'queue');
create trigger actor_mailbox_notify after insert on actor_mailbox for each row execute function notify_channel('mailbox', 'actor_id');
create trigger events_notify        after insert on events        for each row execute function notify_channel('events', 'stream_id');
create trigger outbox_notify        after insert on outbox        for each row execute function notify_channel('outbox', 'topic');
create trigger workflow_runs_notify after insert on workflow_runs for each row execute function notify_channel('workflows', 'id');
create trigger actor_reply_notify   after update of processed_at on actor_mailbox for each row
    when (old.processed_at is null and new.processed_at is not null)
    execute function notify_channel('mailbox_reply', 'message_id');

-- ─────────────────────────── Seed data ──────────────────────────────────────
insert into subscriptions (topic, queue) values
    ('orders', 'order-workflow'),      -- exactly-once  (inbox)
    ('orders', 'order-projection'),    -- at-least-once (idempotent upsert)
    ('orders', 'order-notifications'); -- at-most-once  (ack first)

insert into inventory (sku, available) values
    ('KEYBOARD', 100), ('MOUSE', 250), ('MONITOR', 20), ('LIMITED-EDITION', 3);
