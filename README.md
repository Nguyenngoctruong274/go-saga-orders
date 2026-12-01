# go-saga-orders

[![ci](https://github.com/Nguyenngoctruong274/go-saga-orders/actions/workflows/ci.yml/badge.svg)](https://github.com/Nguyenngoctruong274/go-saga-orders/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/Go-1.25-00ADD8?logo=go&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-Redpanda-E53935?logo=apachekafka&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

An order saga across three services in Go. Placing an order has to reserve
stock in one service and take payment in another, and either both happen or
neither does. There is no distributed transaction to lean on: each service
owns its database, they talk over Kafka, and any of them can crash
mid-flight. This project implements the saga pattern that makes the order
end up consistent anyway, with compensation when a step fails, exactly-once
effects over at-least-once delivery, and a visible timeline of what happened
to every order.

**Contents:** [Why](#why) · [Architecture](#architecture) ·
[Run it](#quick-start) · [Saga lifecycle](#saga-lifecycle) ·
[Messages and Kafka](#messages-and-kafka) ·
[Storage and the outbox](#storage-and-the-outbox) ·
[Orchestration](#orchestration) ·
[Timeouts, retries and dead letters](#timeouts-retries-and-dead-letters) ·
[Participants](#participants) · [API](#api) ·
[Orchestration vs choreography](#orchestration-vs-choreography) ·
[Metrics and alerts](#metrics-and-alerts) ·
[Benchmarks](#benchmarks) · [Design decisions](#design-decisions) ·
[Configuration](#configuration) · [Roadmap](#roadmap)

Built in public over ten days, one tested increment a day
([roadmap](#roadmap)), and released as v1.0.0: a deterministic saga state
machine with fenced attempts, deadlines and compensation; an outbox and
an inbox on both sides of Kafka, so every effect happens once; three
daemons with their own databases; timeouts with backoff, dead-lettered
sagas and operator replay; an idempotent HTTP API with each order's
timeline; a choreography mode on the same participants for comparison;
Prometheus metrics and tested alert rules; a Docker stack driven end to
end in CI. [Design decisions](#design-decisions) explains the choices,
[Benchmarks](#benchmarks) what they cost.

## Why

Every e-commerce or ride-hailing backend has this problem and most solve it
by accident, with a `payment_status` column nobody trusts. The questions
this repository answers with code and tests:

- **Orchestration.** `ordersd` runs an explicit saga per order: reserve
  stock, authorize payment, confirm. Each step is a command on Kafka and a
  reply back; the orchestrator persists where every saga is before acting.
- **Compensation.** When payment is declined after stock was reserved, the
  reservation is released; when a step times out, the saga compensates
  what already happened. Compensations are commands too, and they retry.
- **Exactly-once effects.** Kafka delivers at least once. Every participant
  keeps an inbox of processed message ids in the same transaction as its
  effect, so a redelivered `reserve` reserves nothing twice.
- **Crash safety.** State changes and outgoing messages are written in one
  transaction (an outbox), then relayed; a daemon killed between the two
  resumes without losing or duplicating a command.
- **Choreography compared.** The same participants also run as an
  event-driven choreography (`SAGA_MODE=choreography`), and the same tests
  measure what the orchestrator buys.
- **Visible.** Every order has a saga timeline: steps, attempts, replies,
  compensations, with timestamps; Prometheus metrics and alerts.

## Architecture

```mermaid
flowchart LR
    C[Client] -->|POST /v1/orders| O[ordersd<br/>API + saga orchestrator]
    O --> ODB[(orders DB<br/>orders · sagas · steps · outbox)]
    O -->|commands| K[(Kafka / Redpanda)]
    K -->|replies| O
    K -->|reserve · release| I[inventoryd]
    K -->|authorize · void| P[paymentd]
    I --> IDB[(inventory DB<br/>stock · reservations · inbox)]
    P --> PDB[(payment DB<br/>authorizations · inbox)]
    I -->|replies| K
    P -->|replies| K
    M[Prometheus<br/>alerts.yml] -.->|GET /metrics| O
    M -.-> I
    M -.-> P
```

In choreography mode (`SAGA_MODE=choreography`) the commands and replies
are replaced by events on one topic, `order.events`, which all three
services read; see [Orchestration vs choreography](#orchestration-vs-choreography).

Three daemons from one module and one image. They share nothing but
Kafka: each has its own PostgreSQL database, and every cross-service
effect is a message.

| Package | Responsibility |
|---|---|
| `cmd/ordersd` | Orders API and the saga orchestrator; `ordersd sagas failed\|replay` for operators |
| `cmd/inventoryd` | Stock and reservations; answers `reserve` and `release` |
| `cmd/paymentd` | Payment authorizations; answers `authorize` and `void` |
| `internal/config` | Environment configuration with validation, shared by the three daemons |
| `internal/httpapi` | Probes (`/healthz`, `/readyz`), request ids; in ordersd the `/v1` API: orders, and the operators' saga routes behind a bearer token |
| `internal/service` | Shared lifecycle: tagged JSON logger, HTTP server, graceful shutdown that fails readiness first |
| `internal/saga` | Domain: saga definitions, the instance state machine with fenced attempts, deadlines, retries and compensation, and the timeline; no I/O |
| `internal/message` | Contracts: the versioned JSON envelope, typed payloads, topics and headers, UUIDv7 ids, conversion between saga commands/replies and envelopes; no Kafka dependency |
| `internal/kafka` | franz-go client: idempotent publishing, topic creation, and a group consumer that keeps order per partition, retries in place, dead-letters and commits only handled records |
| `internal/order` | Orders domain: validation and the total in minor units with overflow checks, the place-order saga definition, the payload of each command, order status from saga state; no I/O |
| `internal/postgres` | ordersd's storage: embedded migrations, orders, sagas with steps and timeline, optimistic locking, the outbox and its relay transaction |
| `internal/outbox` | The relay loop: publishes the outbox on wake-up or poll, drains backlogs, backs off on failure, prunes old rows |
| `internal/testdb` | An isolated PostgreSQL schema per test |
| `internal/orchestrator` | Places orders and applies replies: inbox, row lock, transition and commands in one transaction; the local confirm step; dead-letters what can never apply; sweeps timeouts; lists and replays failed sagas; its metrics |
| `internal/choreography` | The other mode: ordersd announces orders and settles them from events; the participants react to events through reaction tables, with the same handlers and runtime |
| `internal/metrics` | Counters, gauges read at scrape time, histograms, in the Prometheus text format |
| `internal/participant` | The participants' runtime: inbox, effect and stored reply in one transaction, the reply published after commit and resent on redelivery; fault injection; the daemon wiring |
| `internal/inventory` | inventoryd's domain: stock, reservations held and released per order, tombstones for releases that come first |
| `internal/payment` | paymentd's domain: authorizations per order, declines over a limit, voids and their tombstones |
| `internal/e2e` | End-to-end tests of the three services over an in-memory Kafka, in both modes, with and without injected faults, over HTTP, and of the metrics and alert rules |
| `deploy/prometheus` | Scrape configuration, alert rules and their `promtool` tests |
| `scripts/smoke.sh` | Drives a running stack end to end: readiness, a confirmed and a declined order, metrics, Prometheus |

## Quick start

The whole system in Docker: PostgreSQL, Redpanda, the three daemons and
Prometheus, then a smoke run that places a confirmed and a declined order
and checks the metrics and Prometheus's targets and rules.

```sh
make stack           # docker compose --profile stack: :8080-8082, Prometheus on :9090
make smoke           # scripts/smoke.sh
SAGA_MODE=choreography make stack   # the other mode (make down first)
make down
```

Or the daemons from source against the compose dependencies:

```sh
make up              # PostgreSQL (orders, inventory, payment DBs) + Redpanda
make run-orders      # :8080
make run-inventory   # :8081, in another shell
make run-payment     # :8082, in another shell

curl -s localhost:8080/healthz   # {"status":"ok"}
curl -s localhost:8080/readyz    # {"status":"ready"}

curl -s -X POST localhost:8080/v1/orders \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: checkout-1' \
  -d '{"customer_id":"cust-1","currency":"VND","items":[{"sku":"TEA-1","quantity":2,"unit_price_minor":45000}]}'
curl -s localhost:8080/v1/orders/<id>   # status and the saga's timeline
```

The operators' saga API is off unless ordersd gets a token:
`SAGA_ADMIN_TOKEN=$(openssl rand -hex 32) make run-orders`.

`make test` runs the unit tests with the race detector (PostgreSQL tests
skip); `make test-db` runs them all against the compose PostgreSQL; `make lint` runs
golangci-lint; `make rules` checks the Prometheus config and runs the
alert rule tests; `make bench` and `make bench-e2e` run the benchmarks;
`make build` puts the three binaries in `bin/`. The Docker
image holds all three daemons; pick one with the entrypoint
(`docker run --entrypoint /paymentd ...`).

### Shutdown

On `SIGTERM` or `SIGINT` a daemon fails `/readyz` immediately, keeps
serving for `SAGA_SHUTDOWN_DRAIN` so the load balancer can move traffic
away, then closes the listener and gives in-flight requests up to
`SAGA_SHUTDOWN_TIMEOUT` to finish. `/healthz` stays green throughout, so
the orchestrator does not restart a pod that is deliberately stopping.

## Saga lifecycle

`internal/saga` is the heart of the project and has no I/O: every
transition takes the current time and returns the next command to send,
and the orchestrator (day 5) stores the saga and moves the messages. That
makes the whole state machine unit-testable and fuzzable.

A **definition** is an ordered list of steps. Each step names an action
command (`inventory.reserve`), an optional compensation (`inventory.release`),
a per-attempt timeout, an attempt budget and a retry backoff. The order
saga is:

| Step | Action | Compensation | Timeout | Attempts | Backoff | Notes |
|---|---|---|---|---|---|---|
| `reserve` | `inventory.reserve` | `inventory.release` | 10s | 3 | 0.5s doubling, ≤ 5s | |
| `pay` | `payment.authorize` | `payment.void` | 10s | 3 | 0.5s doubling, ≤ 5s | |
| `confirm` | `order.confirm` | none | 10s | 3 | none | the pivot: local, cannot be undone, so it goes last |

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> running: Start
    pending --> compensated: Abort
    running --> running: reply succeeded, next step<br/>reply retry / timeout, attempts left
    running --> completed: last step succeeded
    running --> compensating: reply failed · attempts exhausted · Abort
    compensating --> compensating: compensation succeeded, previous step<br/>retry / timeout, attempts left
    compensating --> compensated: nothing left to undo
    compensating --> failed: compensation refused or exhausted
    failed --> compensating: Replay (operator)
    completed --> [*]
    compensated --> [*]
    failed --> [*]
```

The rules the tests and the fuzzer pin down:

- **One thing in flight.** A running saga has exactly one step running; a
  compensating saga exactly one compensation. Everything after it is
  pending (forward) or already undone (backward).
- **Fenced attempts.** Every command carries the step's attempt number,
  which increases on every send, action or compensation. A reply must
  quote the saga, the step and the live attempt; anything else is
  `ErrStaleReply` and changes nothing. A late reply to a timed-out attempt
  cannot resurrect a step.
- **Three outcomes.** `succeeded` advances. `failed` is the participant's
  final answer (out of stock, card declined): it did nothing, so the step
  is not compensated, and the saga turns around. `retry` means it did
  nothing *this time*: the command is re-sent until the budget is spent,
  then treated as failed.
- **Timeouts are not failures.** A lost reply is retried like `retry`.
  When the budget is spent, the step's outcome is *unknown*: it may have
  taken effect, so it is compensated along with the steps before it.
  Participants' compensations must therefore tolerate undoing something
  that never happened (day 6).
- **Compensations get their own budget** and the same timeout. One that is
  refused, or keeps timing out, moves the saga to `failed`: nothing more
  happens automatically: the saga is dead-lettered until an operator
  replays it.
- **Backoff.** A retry (after `retry` or a timeout) is sent after the
  step's backoff, doubling with each attempt up to a cap; a first attempt,
  including a step's first compensation, goes at once. The deadline counts
  the full timeout from the end of the backoff, so a held-back command is
  never timed out before it is sent.
- **Replay** is the only way out of `failed`: the refused compensation is
  sent again with a fresh budget and the saga resumes compensating. It
  can fail again and be replayed again.
- **Pivots.** A step without a compensation stands if a later step fails;
  definitions put such steps last.
- **Abort** of a pending saga compensates it on the spot; of a running one
  marks the step in flight aborted (outcome unknown, so undone too) and
  starts compensating. A saga already compensating or finished is left
  alone.
- **Version and timeline.** Each accepted transition bumps `Version`, for
  optimistic locking when the saga is stored, and appends an event
  (`step_sent`, `step_failed`, `compensation_sent`, `compensated`, ...)
  that becomes the order's timeline in the API.

`FuzzSagaInvariants` feeds a four-step definition random replies, timeouts,
aborts and replays, including stale attempts, wrong steps, other sagas and unknown
outcomes, and checks all of the above after every operation; CI runs it
for 20 seconds on each push.

## Messages and Kafka

### The envelope

Every message, command or reply, is one JSON envelope:

```json
{
  "version": 1,
  "id": "01a1c9d5-e280-7a3c-9d2e-5b8f0c1d2e3f",
  "kind": "command",
  "type": "inventory.reserve",
  "source": "ordersd",
  "saga_id": "saga-1", "step": "reserve", "attempt": 1, "subject": "order-42",
  "correlation_id": "saga-1",
  "occurred_at": "2026-11-11T09:00:00Z",
  "deadline": "2026-11-11T09:00:10Z",
  "payload": {"order_id": "order-42", "items": [{"sku": "TEA-1", "quantity": 2}]}
}
```

- **Fencing travels with the message.** `saga_id`, `step` and `attempt`
  are what the saga needs to accept or ignore a reply; a reply copies
  them from its command, so a reply to an attempt that already timed out
  is recognised as stale after crossing Kafka twice (the round-trip test
  applies the same reply twice and gets `ErrStaleReply` the second time).
- **Correlation and causation.** `correlation_id` is the saga id on every
  message of the saga; `causation_id` is the id of the message that
  caused this one (a reply names its command; a command names the reply
  that advanced the saga). The whole conversation can be rebuilt from
  logs alone.
- **Ids are UUIDv7**: time-ordered, so the inbox tables of day 5 append
  at the end of their index, and monotonic within a process even when
  the clock steps back.
- **Versioning.** Readers ignore fields they do not know, in the envelope
  and in payloads, so a producer can add an optional field first and
  consumers learn it later. Anything else (renaming, removing, changing a
  meaning) bumps `version`; a reader refuses a version newer than its own
  with `ErrUnsupportedVersion` instead of half understanding it. An
  outcome a reader does not know is refused too: guessing would advance
  or compensate a saga wrongly.
- **Payloads are typed** (`ReservePayload`, `AuthorizePayload`, ...) and
  validated on both ends; money is `amount_minor` (an integer in the
  currency's minor unit) plus an ISO 4217 code, never a float.
- **Bounded.** An envelope over 256 KiB is refused before it reaches the
  broker. `FuzzUnmarshal` checks that nothing panics, every error is
  classified, and whatever is accepted re-encodes to the same envelope.

### Topics, keys and headers

| Topic | Written by | Read by | Holds |
|---|---|---|---|
| `inventory.commands` | ordersd | inventoryd | `inventory.reserve`, `inventory.release` |
| `payment.commands` | ordersd | paymentd | `payment.authorize`, `payment.void` |
| `saga.replies` | inventoryd, paymentd | ordersd | `*.reply` |
| `order.events` | all three, in choreography mode | all three, each with its own group | `order.placed`, `inventory.reserved`, `inventory.rejected`, `payment.authorized`, `payment.declined`, `inventory.released` |
| `<topic>.dlq` | the consumer of `<topic>` | an operator | records that could never be handled |

Every record is keyed by **saga id**, so all the messages of one saga go
to one partition and are read in the order they were written: a
`release` can never overtake the `reserve` it undoes. Six partitions per
topic, fixed up front, because changing the count later moves keys
between partitions. `ordersd` creates the topics at start (retrying until
the broker answers); every daemon's `/readyz` fails while its broker is
unreachable.

Headers mirror the envelope (`message-id`, `message-type`,
`message-version`, `saga-id`, `correlation-id`, `causation-id`,
`content-type`) so tools can route and trace without parsing bodies. The
body stays the source of truth: a record whose headers or key disagree
with its body is rejected.

### The client

`internal/kafka` wraps [franz-go](https://github.com/twmb/franz-go).

- **Publishing** is idempotent with acknowledgement from every in-sync
  replica: a retried send is not written twice, and an acknowledged
  record survives a broker loss.
- **Consuming** is at-least-once, in a consumer group. Partitions are
  handled in parallel, the records of one partition one at a time, in
  order. Offsets are committed after the records they cover were handled,
  and rebalances wait until the batch is done, so a partition never moves
  to another process with handled records uncommitted or unhandled ones
  committed.
- **Errors.** A handler error is transient by default: the same record is
  handed over again with a doubling backoff, holding back its partition
  (and only it) rather than letting later messages of the same saga
  overtake it. An error wrapped with `kafka.Permanent` (a record that
  does not decode, a command nobody knows) sends the record to
  `<topic>.dlq` with the error and its original topic, partition and
  offset, and the partition moves on.
- **Stopping** commits what was handled and leaves the group, so the
  partitions move at once; a record in progress is handed to whoever
  resumes, which is why handlers must be idempotent (the inbox of day 5).

The tests run against `kfake`, franz-go's in-memory Kafka, which speaks
the real wire protocol over TCP: order per saga for 8 sagas spread over 6
partitions; headers and keys through the broker; a record failing three
times and then succeeding, with the records behind it waiting; a poison
record dead-lettered with its provenance while the next one is handled;
a restarted member resuming after its commits while another group reads
everything; a member stopped mid-record handing that record, and only
that one, to its successor. Making the consumer commit everything it
polled, or skip failed records, makes two of them fail.

## Storage and the outbox

`ordersd` owns one PostgreSQL database (the participants will have their
own). Its schema is in embedded migrations, applied at start under an
advisory lock:

| Table | Holds |
|---|---|
| `orders` | The order: customer, items, total in minor units, currency, status (`pending`, `confirmed`, `rejected`, `failed`) |
| `sagas` | One row per saga: state, the step in flight, version, reason, deadline of the command in flight (indexed for the timeout sweeper); unique per (definition, order) |
| `saga_steps` | Each step's status, attempt (the fencing token), tries, deadline, last reason |
| `saga_events` | The timeline, append-only, numbered per saga |
| `outbox` | Records to publish: topic, key, value, headers; `available_at` (later than now for a retry in its backoff); `published_at` once relayed |

The CHECK constraints restate the domain: a running or compensating saga
has exactly one step in flight and a deadline, a finished one has
neither; a step is in flight exactly when it has a deadline; amounts are
positive, currencies ISO 4217. A bug in a query cannot store a saga the
state machine would never produce.

**One transaction per decision.** Placing an order writes the order, the
saga (started), its steps, its first timeline events and the
`inventory.reserve` command to the outbox together: either all of it
exists or none of it. Every later transition (`SaveSaga`) updates the
saga and its steps, appends the new timeline entries, queues the commands
it decided and, when the saga finishes, sets the order's status, again in
one transaction.

**Optimistic locking.** A transition names the version it read; the
`UPDATE ... WHERE version = $read` matches nothing if someone else saved
first, and the whole transaction is refused with `ErrConflict`, commands
included. Two replies racing for one saga cannot both apply:
`TestConcurrentSavesExactlyOneWins` has 12 writers decide from the same
read and checks that exactly one wins and only its command is queued.
The timeline is append-only: a saga whose timeline is shorter than what
is stored is refused rather than written back.

**The relay.** The outbox is published by `internal/outbox`:

- **One relay at a time.** Each round takes a transaction-scoped advisory
  lock with `pg_try_advisory_xact_lock`; an instance that does not get it
  publishes nothing and tries again later. With two relays, one could
  send a saga's second command while the other still held its first.
- **In order, and never out of order on failure.** Rows go out in id
  order. If a row fails, the later rows of the same saga are not marked
  even if Kafka took them: they go out again after the failed one on the
  next round. A saga's messages may be duplicated, never reordered;
  consumers drop duplicates by message id (the inbox of day 5). Other
  sagas are not held back.
- **Fast without polling hard.** The store calls `Wake` after every commit
  that queued records, so an order's reservation leaves within
  milliseconds; the 200 ms poll only picks up rows written by other
  instances. Full batches are followed at once by the next; a failed
  round backs off, doubling up to 5 s, and a wake-up does not cut the
  backoff short.
- **Pruned, not lost.** Published rows are kept 24 hours for inspection,
  then deleted; unpublished rows are never pruned, however old.

Tested against a real PostgreSQL: atomic creation (an outbox row the
database refuses leaves no order and no saga behind), the order statuses
for each way a saga ends, the CHECK constraints refusing ten impossible
rows, the relay's order with and without a failing record, a second relay
giving up at once while the first holds the lock, pruning; and end to
end, orders placed in PostgreSQL reaching an in-memory Kafka through the
relay with an hour-long poll interval, so only the wake-up can have sent
them. Removing the version check, the advisory lock or the per-saga hold
on failure each makes a test fail.

## Orchestration

`internal/orchestrator` is the only code that moves a saga. It has no
state of its own: every decision reads the saga from the database and
writes it back in the same transaction, so any `ordersd` instance can
handle any reply, and any of them can die at any moment.

**Placing an order** validates it, creates the order and its saga, starts
the saga and queues `inventory.reserve`, in one transaction; the relay
publishes the command. Order and saga ids are UUIDv7.

**A reply** arrives on `saga.replies`, read by the consumer group
`ordersd-orchestrator`, and is handled in one transaction:

1. **Inbox.** `INSERT INTO inbox (message_id) ... ON CONFLICT DO NOTHING`.
   If the id is already there, the reply was processed before (Kafka
   delivers at least once): it is dropped without touching the saga.
2. **Lock.** The saga row is read `FOR UPDATE`. Two replies for one saga,
   handled by two instances at once, take turns instead of racing; the
   second one decides on what the first wrote rather than failing at the
   version check (`TestProcessReplyLocksTheSaga` interleaves them
   deterministically).
3. **Decide.** The reply is applied to the saga. A stale reply (an attempt
   that was retried or timed out) or one for a finished saga changes
   nothing and is only recorded in the inbox. The **confirm** step is
   local: when the saga reaches it, the orchestrator applies it on the
   spot, so the payment reply that completes the saga also confirms the
   order in the same transaction.
4. **Write.** The transition, the new timeline entries, the next command
   (with the reply as its `causation_id`) and, if the saga ended, the
   order's status.

If anything fails before the commit, nothing is written, the inbox entry
included, and the consumer hands the reply over again. If the process
dies after the commit but before Kafka records the offset, the reply comes
back and the inbox drops it. `TestCrashAfterCommitBeforeOffset` makes
every reply fail once *after* it was applied: the order still ends
confirmed, each participant receives each command once, and the timeline
shows each step sent once.

The fencing of day 2 would also reject most duplicates on its own (they
quote an attempt that is no longer live), so the inbox is a second line:
it makes a duplicate cheap (no saga load, no lock) and explicit in the
data, and the participants of day 6, whose effects are not fenced, rely
on the same pattern. Inbox entries are kept a week, longer than the
retention of `saga.replies`, so no reply can come back after its entry
is gone.

A record that can never apply (not a reply, or a reply for a saga that
does not exist) is dead-lettered to `saga.replies.dlq`; a database error
is retried in place, holding back that partition only.

`TestEndToEndOverKafka` runs `ordersd`'s parts as in production (store,
relay, orchestrator consumer) against PostgreSQL and an in-memory Kafka,
with stand-in participants that answer by a rule: one order is
confirmed, the other's payment is declined and its stock released, with
exactly the commands each path needs.

## Timeouts, retries and dead letters

Replies get lost: a participant is down, its reply is dropped, a
partition stalls. Every command in flight has a deadline, stored on the
saga row (`sagas.deadline`, indexed), and ordersd sweeps for overdue ones
every `SAGA_TIMEOUT_SWEEP`:

```
SELECT id FROM sagas WHERE deadline <= $now ORDER BY deadline LIMIT 100 FOR UPDATE SKIP LOCKED
```

Each overdue saga is then moved in its own transaction, under the same
row lock replies take, so a reply and a timeout racing for one saga take
turns: whichever comes second finds the attempt settled and does nothing
(`TestAReplyBeforeTheSweepWins`). Sagas locked at that moment are skipped
and picked up by the next sweep. Every instance sweeps; no leader is
needed.

**Backoff lives in the outbox.** A retried command is written to the
outbox with `available_at = now() + backoff`, on the database's clock,
and the relay only publishes rows that are due, so instances with skewed
clocks agree on when a retry goes out. A saga has nothing queued behind a
held-back command (it waits for that command's reply), so holding it back
does not reorder anything; and if the saga moves on while the command is
still held (an abort), the held row is withdrawn in the same transaction,
since its attempt could no longer be answered. Held rows do not count as
outbox backlog.

**Giving up.** After the last attempt a forward step's outcome is
unknown, so it is compensated along with everything before it
(`TestLostRepliesAreRetriedWithBackoffThenCompensated`). A compensation
that keeps timing out, or is refused, fails the saga and its order:
nothing more can be done safely without a person.

**Dead letters and replay.** Failed sagas are the dead letters. An
operator lists them and, once the cause is fixed, replays one:

```console
$ ordersd sagas failed
SAGA                                  ORDER                                 FAILED AT             REASON
0193c6e2-...                          0193c6e2-...                          2026-11-18T03:12:44Z  compensation of reserve timed out: no reply after 3 attempts

$ ordersd sagas replay 0193c6e2-... "truong: inventoryd restored after the disk filled up"
saga 0193c6e2-... replayed: now compensating, order 0193c6e2-... goes back to pending until it finishes
```

The commands use the daemon's configuration and database and can run
while it serves: a replay is an ordinary transition, and the running
relay publishes the compensation it queued. The note goes on the saga's
timeline (`replayed`), and the order is `pending` until the replayed
compensation settles it (`TestTimedOutCompensationIsDeadLetteredAndReplayed`).
The same two operations, and abort, are in the [API](#api).

## Participants

`inventoryd` and `paymentd` each own a database and consume their own
command topic (consumer groups `inventoryd` and `paymentd`). They share
one runtime, `internal/participant`, which makes the guarantee every
participant needs: **one effect and one reply per command**, however many
times Kafka delivers it.

For each command, in one transaction on the participant's database:

1. the message id goes into the inbox (`ON CONFLICT DO NOTHING`);
2. the domain handler makes its change (holds stock, records an
   authorization) or refuses (out of stock, declined);
3. the reply it decided is stored on the inbox row.

The reply is published **after** the commit. If the process dies before
the commit, nothing happened and the redelivered command is handled anew.
If it dies after the commit, the reply was never sent: the command comes
back, the inbox finds it, and the **stored** reply, the same message with
the same id, is published again instead of running the handler a second
time. The orchestrator's inbox then drops whichever copy arrives second.

The domains add what the runtime cannot know:

| | inventoryd | paymentd |
|---|---|---|
| Action | `reserve`: hold every line of the order, or none; rows locked in SKU order so two orders cannot deadlock | `authorize`: hold the amount unless it is over `SAGA_PAYMENT_LIMIT_MINOR` |
| Same order again (a retried attempt) | succeeds without holding more | succeeds if the amount is the same, fails otherwise |
| Compensation | `release`: give back what the order holds | `void`: release the authorization |
| Compensating nothing | succeeds, and leaves a tombstone | succeeds, and leaves a tombstone |
| Action after its compensation | refused (the tombstone), or stock would be held forever | refused, or money would be held forever |
| Invariant in the schema | `reserved <= on_hand`, never negative | one row per order; a voided row keeps its amount |

The last two rows are the classic saga anomaly: the orchestrator timed a
reserve out, compensated it, and then the reserve arrived. Commands of one
order are serialised by a transaction-scoped advisory lock, so a release
cannot commit its tombstone between a reserve's check and its writes.

**Fault injection.** `SAGA_FAULT_FAIL_RATE` makes a command fail on
receipt, as if the process died before doing anything;
`SAGA_FAULT_DROP_REPLY_RATE` loses the reply after the effect committed,
as if it died between the two. Both are real failures for the rest of the
system: the consumer retries, the inbox and the stored reply do their
work.

**End to end** (`internal/e2e`): the three services wired as their
`main` functions wire them, each on its own PostgreSQL schema, over an
in-memory Kafka.

- An order is confirmed: stock held, amount authorized.
- A payment over the limit is declined: the order is rejected and the
  stock released.
- An order short of stock is rejected without paymentd ever hearing of
  it.
- **Under faults:** 24 orders for 16 units, with both participants
  failing a third of their commands on receipt and losing a third of
  their replies. Every order settles, exactly 16 are confirmed, inventoryd
  holds exactly 16 units, paymentd holds exactly the confirmed amounts,
  and no rejected order has money or stock held.
- **Payment outage** (`TestPaymentOutage`): paymentd fails every command
  while an order waits for its authorization. Three timeouts later the
  saga compensates; when paymentd comes back it handles the three late
  authorizations and then the void, in partition order, and ends with the
  authorization voided and the stock back on the shelf.

The real binaries were run the same way against a local broker and
PostgreSQL, inventoryd with both fault rates at 0.3: one order confirmed,
one declined with its reservation released.

## API

ordersd serves JSON over HTTP. Money is an integer in the currency's
minor unit, times are RFC 3339 in UTC, ids are UUIDv7, and every response
carries an `X-Request-Id` (the caller's, if it sent a plausible one).
Errors have one shape:

```json
{"error": {"code": "invalid_order", "message": "invalid order: currency \"vnd\" is not an ISO 4217 code"}}
```

| Method and path | | Answers |
|---|---|---|
| `POST /v1/orders` | public | `201` with `Location` and the order; `200` and `Idempotent-Replayed: true` for a repeated `Idempotency-Key`; `422` `invalid_order` or `idempotency_key_reused` |
| `GET /v1/orders/{id}` | public | the order, its saga's steps and the whole timeline; `404` |
| `GET /v1/sagas?state=&limit=&cursor=` | admin | a page of sagas, newest first (`limit` 1 to 500, default 50), and `next_cursor` while there is more |
| `GET /v1/sagas/{id}` | admin | the saga with steps and timeline |
| `POST /v1/sagas/{id}/abort` `{"reason": "..."}` | admin | stops a saga still going forward and compensates it, the step in flight included; `409` `not_abortable` once it is compensating or finished |
| `POST /v1/sagas/{id}/replay` `{"note": "..."}` | admin | replays a failed saga's compensation; `409` `not_failed` otherwise |

**Idempotent placement.** A client that times out on `POST /v1/orders`
cannot know whether the order was placed. With an `Idempotency-Key` it
retries safely: the key is unique per customer in the database
(`orders_idempotency`), and a repeat returns the order the first request
placed, in whatever state it is now, without queuing anything. The
request's fingerprint (customer, currency, items, hashed with
length-prefixed fields) is stored with the key, so the same key with a
different order is refused instead of silently answered with the wrong
one. Eight identical requests racing place one order and one reservation
(`TestIdempotentPlaceOrder`).

**Operators.** The saga routes exist only when `SAGA_ADMIN_TOKEN` is set
(at least 32 characters) and require it as a bearer token, compared in
constant time; the token is never logged or echoed in a configuration
error. Abort and replay require a reason or a note saying who and why,
which goes on the saga's timeline and, for an abort, becomes the order's
reason. Listing is keyset-paginated on `(created_at, id)`, with indexes
for it, so pages stay stable while new orders arrive. `ordersd sagas
failed|replay` does the same from a shell next to the database.

**Bodies** are limited to 1 MiB, must be `application/json`, and must be
one JSON object without unknown fields. Internal errors answer `500` with
no detail and are logged with the request id.

**End to end** (`internal/e2e`, over HTTP): an order is placed, polled
until confirmed with its full timeline, retried with its key without
reserving twice, and found in the saga list; and an order stuck on an
unreachable paymentd is aborted through the API, its late authorization
voided and its stock released once paymentd returns.

## Orchestration vs choreography

The same saga can run without anyone driving it. With `SAGA_MODE=choreography`
(on all three daemons) ordersd writes the order and an `order.placed`
event in one transaction, and each service reacts to the events it cares
about and announces what it did, on one topic keyed by order id:

```mermaid
sequenceDiagram
    participant O as ordersd
    participant I as inventoryd
    participant P as paymentd
    O->>I: order.placed
    alt stock available
        I->>P: inventory.reserved
        alt payment authorized
            P->>O: payment.authorized (order confirmed)
        else declined
            P->>I: payment.declined
            I->>O: inventory.released (order rejected)
        end
    else not enough stock
        I->>O: inventory.rejected (order rejected)
    end
```

The participants' domains and runtime are unchanged. `internal/choreography`
holds two reaction tables that map an event onto the command the
orchestrator would have sent (`order.placed` → `inventory.reserve`) and the
handler's outcome onto the next event; the command takes the event's id,
so the participant's inbox admits one reaction per event and a
redelivered event announces the stored answer again. Events carry the
order forward (items, amount, currency), since nobody else holds it.

Both modes run the same workload in `TestOrchestrationAndChoreographyAgree`
and `TestOutageWithoutAnOrchestrator`:

| | Orchestration | Choreography |
|---|---|---|
| Outcome of the workload (confirmed, declined, out of stock) | confirmed, rejected, rejected; one unit held | the same |
| Messages for the three orders | 12 (a command and a reply per step) | 9 (one event per step) |
| Where the saga's logic lives | `order.Saga`, one definition | two reaction tables in two services, plus ordersd's outcome map |
| What an operator can see | each order's saga: steps, attempts, timeline | the order's status; the rest is in three services' logs |
| A participant that never answers | deadline, 3 attempts with backoff, compensation; if the compensation cannot finish either, the saga fails, the order says so and `SagaDeadLettered` pages | nothing notices: the order stays pending with its stock held; the only trace is the consumer retrying (`KafkaHandlerRetrying`) |
| Abort, replay, `GET /v1/sagas` | yes | no (the routes are not registered) |
| Adding a step | one line in the definition | a new event and reactions in every service that must hear of it |

The choreography is lighter on the wire and has no central component to
run, which is why it suits loosely coupled flows where a missing reaction
is harmless. For this one, money and stock are held between steps, so a
stuck order has a cost, and the orchestrator's deadlines, timeline and
operator actions are what make that cost visible and bounded. The
orchestrator is the default.

## Metrics and alerts

Every daemon serves `GET /metrics` in the Prometheus text format, written
by `internal/metrics` (about two hundred lines: counters, histograms, and
gauges read from the database at scrape time) rather than a client
library, so the daemons keep their two-library dependency list.

| Metric | Type | Labels | From |
|---|---|---|---|
| `saga_started_total` | counter | | ordersd |
| `saga_finished_total` | counter | `state` | ordersd |
| `saga_duration_seconds` | histogram | `state` | ordersd: start to terminal state |
| `saga_replies_total` | counter | `step`, `kind`, `outcome` | ordersd: replies applied |
| `saga_replies_ignored_total` | counter | `reason` (`stale`, `duplicate`) | ordersd |
| `saga_timeouts_total` | counter | `step`, `kind` | ordersd's sweeper |
| `saga_operator_actions_total` | counter | `action` (`abort`, `replay`) | ordersd |
| `saga_failed`, `saga_in_flight` | gauge | | ordersd, from PostgreSQL |
| `outbox_backlog`, `outbox_oldest_seconds` | gauge | | ordersd, from PostgreSQL |
| `participant_messages_total` | counter | `type`, `outcome` | inventoryd, paymentd |
| `participant_duplicates_total` | counter | `type` | inventoryd, paymentd |
| `participant_injected_faults_total` | counter | `kind` | inventoryd, paymentd |
| `kafka_handler_retries_total`, `kafka_dead_letters_total` | counter | `topic` | every consumer |
| `http_requests_total` | counter | `route`, `code` | every daemon; the route is the mux pattern, never the raw path |
| `http_request_duration_seconds` | histogram | `route` | every daemon |
| `process_start_time_seconds`, `go_goroutines` | gauge | | every daemon |

`deploy/prometheus/alerts.yml` turns them into alerts, each with what to
do: `SagaDeadLettered` and `OutboxStalled`, `SagasNotFinishing`,
`HTTPErrors` and `DaemonDown` page; `SagaTimeoutsHigh`, `SagaSlow`,
`SagaRejectionsHigh`, `KafkaDeadLetters`, `KafkaHandlerRetrying`,
`FaultInjectionOn` and `DaemonRestarting` open a ticket.
`TestAlertsUseExportedMetrics` reads every expression and fails if it
names a metric no daemon exports, so a renamed metric cannot silently
disable an alert; `deploy/prometheus/alerts_test.yml` feeds the rules
series with `promtool test rules` and checks that each alert fires when it
should, with its labels and text, and stays quiet when it should not; `TestMetricsTellWhatHappened` runs three orders and
reads the story back from the three services' metrics.

## Benchmarks

Measured with `make bench` and `make bench-e2e` in a 2-core Linux
container (Intel Xeon, 2.1 GHz), PostgreSQL 16 on the same machine with
`fsync` on, and the in-memory Kafka (kfake) the tests use. They measure
this code, not a Kafka cluster.

| Benchmark | Result |
|---|---|
| A saga, created and run through its three steps (`saga.BenchmarkHappyPath`) | 2.1 µs, 17 allocations |
| Payment declined and reservation released (`BenchmarkCompensation`) | 2.4 µs |
| A command wrapped, encoded, decoded and read back (`message.BenchmarkCommandRoundTrip`) | 13 µs |
| Counter increment from both cores (`metrics.BenchmarkCounterInc`) | 86 ns, 0 allocations |
| Histogram observation (`BenchmarkHistogramObserve`) | 72 ns, 0 allocations |
| Scrape of a registry the size of ordersd's (`BenchmarkScrape`) | 76 µs, 19 KB |
| Order placed to confirmed, one at a time (`e2e.BenchmarkOrderLatency`) | orchestration 21 ms, choreography 12 ms |
| Orders confirmed per second, 8 clients (`e2e.BenchmarkOrdersEndToEnd`) | orchestration 98, choreography 205 |
| Messages per confirmed order | orchestration 4, choreography 3 |

The state machine and the contracts cost microseconds; an order's time
is spent in hops. In orchestration a confirmed order crosses Kafka four
times and ordersd's relay twice (reserve out, reply in, authorize out,
reply in), each hop a consumer poll and a PostgreSQL transaction that
commits to disk; the choreography crosses three times and relays once,
hence half the latency and twice the throughput on this machine. A CPU
profile of the throughput run shows the process busy a third of the
time, most of it in syscalls: the bottleneck is round trips, not Go code.
Removing the saga's redundant writes (unchanged steps, a count of the
timeline) was tried and made no measurable difference, so it was not
kept.

The metrics were measured before they were tuned: a scrape took 492 µs
and 1.2 MB, because each label value built a new `strings.Replacer`, and
each counter increment allocated its series key. Shared replacers and a
fixed-size array as the key brought them to the numbers above.

## Design decisions

- **Orchestration by default, choreography to compare.** Money and stock
  are held between steps, so a stuck order has a cost. A saga per order
  gives every order a deadline, a bounded number of retries, a timeline
  and an operator's abort and replay; the choreography is faster and has
  no central component, and leaves a stuck order pending with nobody
  noticing (`TestOutageWithoutAnOrchestrator`).
- **A pure state machine.** `internal/saga` takes the clock as an
  argument and does no I/O, so every transition is unit-tested and fuzzed;
  the orchestrator only loads, decides and saves.
- **Fenced attempts instead of trusting order.** Every command carries
  its step's attempt number, and a reply that quotes another is ignored.
  Late replies to retried or timed-out attempts cannot move a saga.
- **Unknown means undo.** A step that timed out may have happened, so it
  is compensated, and every compensation tolerates undoing nothing
  (tombstones refuse the action if it arrives afterwards).
- **Outbox and inbox, never a dual write.** A transition and the commands
  it decided commit together and are relayed after; every consumer records
  a message's id in the transaction of its effect and stores its answer,
  so a redelivery is answered again, not applied again.
- **One relay, ordered per saga.** A transaction-scoped advisory lock
  makes one ordersd instance publish at a time, and a failed row holds
  back the rows of its saga only: messages of one saga may repeat, never
  reorder.
- **Backoff in the database.** A retry is an outbox row due later on the
  database's clock, so instances with skewed clocks agree on when it
  goes, and the sweeper needs no timers of its own.
- **PostgreSQL row locks rather than distributed locks.** Replies,
  timeouts and operators all take the saga's row lock; any instance can
  handle anything, and a race resolves to "the second one finds the
  attempt settled".
- **Integer money, ISO currencies, checked overflow.** Totals are int64
  minor units with overflow checks; floats never appear.
- **Few dependencies.** franz-go and lib/pq. The metrics are a small
  exposition writer, topics are created with raw protocol requests, and
  the tests run against PostgreSQL and an in-memory Kafka that speaks the
  real protocol, so CI needs nothing but a PostgreSQL service.
- **Failure is tested, not assumed.** Fault injection on both
  participants, a crash between commit and offset, a broker outage, a
  participant that never answers, racing replies and racing clients each
  have a test; CI also runs the fuzzer, the alert rule tests and the
  whole stack in Docker in both modes.

## Configuration

All three daemons read the same variables; each deployment sets its own
database. Boolean-free and fail-fast: a misconfigured daemon lists every
invalid variable at once and exits.

| Variable | Default | Description |
|---|---|---|
| `SAGA_HTTP_ADDR` | `:8080` ordersd, `:8081` inventoryd, `:8082` paymentd | HTTP listen address |
| `SAGA_DATABASE_URL` | required | `postgres://` URL of this daemon's own database |
| `SAGA_DB_MAX_CONNS` | `20` | Maximum open database connections |
| `SAGA_KAFKA_BROKERS` | required | Comma-separated bootstrap brokers, `host:port` |
| `SAGA_KAFKA_REPLICATION` | `1` | Replication factor of the topics `ordersd` creates (1 to 7; 3 in production) |
| `SAGA_INVENTORY_STOCK` | *(empty)* | inventoryd: stock levels set at start, `SKU=units,SKU=units` (`make run-inventory` sets a demo stock) |
| `SAGA_PAYMENT_LIMIT_MINOR` | `10000000` | paymentd: authorizations above this amount, in minor units, are declined |
| `SAGA_FAULT_FAIL_RATE` | `0` | inventoryd, paymentd: chance (0 to below 1) that a command fails on receipt, for chaos runs |
| `SAGA_FAULT_DROP_REPLY_RATE` | `0` | inventoryd, paymentd: chance that a reply is lost after its effect committed |
| `SAGA_MODE` | `orchestration` | `orchestration` or `choreography`; all three daemons must agree |
| `SAGA_ADMIN_TOKEN` | *(empty)* | ordersd: bearer token of the operators' `/v1/sagas` API, at least 32 characters; empty leaves that API out |
| `SAGA_TIMEOUT_SWEEP` | `1s` | ordersd: how often commands past their deadline are looked for (at least `10ms`) |
| `SAGA_LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |
| `SAGA_SHUTDOWN_TIMEOUT` | `15s` | Time for in-flight requests to finish after the listener closes |
| `SAGA_SHUTDOWN_DRAIN` | `0s` | Time to keep serving with `/readyz` failing before the listener closes |

## Roadmap

- [x] **Day 1**: Scaffold: three daemons, config, probes, slog, graceful shutdown, Docker, compose with PostgreSQL and Redpanda, CI
- [x] **Day 2**: Saga domain: steps with action and compensation, state machine with fenced transitions, deadlines; fuzzing
- [x] **Day 3**: Message contracts: versioned JSON envelopes with saga, correlation and causation ids; topics and headers; Kafka client over franz-go, tested against an in-memory broker
- [x] **Day 4**: Schema and store: orders, sagas, steps, outbox; saga creation and step transitions in one transaction; outbox relay to Kafka, ordered per saga
- [x] **Day 5**: Orchestrator: consume replies, advance or compensate, inbox for idempotent replies, recovery of in-flight sagas after a crash
- [x] **Day 6**: Participants: inventoryd (reserve, release) and paymentd (authorize, void) with inbox deduplication and fault injection; end-to-end happy path and compensation
- [x] **Day 7**: Timeouts and retries: step deadlines, backoff for retriable replies, timeout triggers compensation, dead-lettered sagas, operator replay
- [x] **Day 8**: API: `POST /v1/orders`, `GET /v1/orders/{id}` with the saga timeline, `GET /v1/sagas`, abort and replay; end-to-end tests over Kafka and PostgreSQL
- [x] **Day 9**: Choreography mode with the same participants; orchestration vs choreography compared; metrics and alerts
- [x] **Day 10**: Docker stack (three daemons, Redpanda, PostgreSQL, Prometheus), benchmarks, design decisions, v1.0.0

## Notes

- Go 1.25. kfake, the in-memory broker the tests use, needs it, and
  franz-go is pinned to the last releases that build with it. The build
  environment of this project cannot reach `golang.org/x`, so `kadm`
  (which imports `golang.org/x/crypto`) is not used: topics are created
  with a raw `CreateTopics` request through `kmsg`. For the same reason
  the metrics are written by `internal/metrics` instead of
  `prometheus/client_golang`.

## License

MIT, see [LICENSE](LICENSE).
