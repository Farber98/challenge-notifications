# Robust mobile notifications

A notification service for care homes. It takes an event, fans it out to the
recipient's devices, and delivers each one exactly once, in order, even when
the push provider misbehaves.

The writeup is in [SUBMISSION.md](SUBMISSION.md): some of the choices we made,
the tradeoffs, and the measured run. The challenge's own brief is in
[CHALLENGE.md](CHALLENGE.md).

## Project layout

```
.
├── README.md           - this file: how the service works
├── SUBMISSION.md       - the writeup: the choices, the tradeoffs, the measured run
├── CHALLENGE.md        - the challenge's brief, as it came
├── Makefile            - convenience targets (see `make help`)
├── cmd/teton/          - main: config, pools, migrations, wiring, signals
├── internal/
│   ├── httpapi/        - HTTP edge: routes, decode, status codes
│   ├── ingestion/      - accept an event, map priority, place in order
│   ├── deviceregistry/ - register and remove device tokens
│   ├── delivery/       - claim rows, push, classify answers, retry, confirm
│   ├── gateway/        - the push provider client and its attempt log
│   ├── store/          - every SQL statement, schema, migrations
│   ├── observability/  - metrics, gauges, sampler
│   ├── config/         - environment variables to typed config
│   └── testdb/         - throwaway Postgres for integration tests
├── register_devices.py - registers the devices the harness needs
├── compose.yaml        - Postgres
├── Dockerfile          - the service as an image
├── diagrams/           - sequence and state diagrams per capability
├── mock_gateway/       - the push gateway simulator (read its README)
├── load_harness/       - submits N events to your /notify endpoint
├── eval/               - scenario runner + scorecard
└── example_solution/   - the challenge's stub, for the API contract
```

Packages are cut by capability, and dependencies point one way: `httpapi` calls
`ingestion`, `deviceregistry` and `delivery`; those reach SQL only through
`store`, each declaring the interface it needs; `delivery` calls `gateway`;
`cmd/teton` wires them together.

## Running it

See [Running it](SUBMISSION.md#running-it) in SUBMISSION.md for the commands,
and [Reported metrics](SUBMISSION.md#reported-metrics) for the numbers they
produce.

## How it works

```mermaid
flowchart LR
    upstream["Upstream"] -->|"POST /notify"| api["HTTP API"]
    api -->|"one transaction"| db[("Postgres")]
    db -->|"claim: SKIP LOCKED"| workers["Workers"]
    workers -->|"POST /push"| gw["Push gateway"]
    gw -->|"delivery confirmation"| api
```

`POST /notify` accepts events in one transaction, through `ingestion` and
`store`: it writes the event, takes the recipient's devices as they are at
that moment (so the set is frozen), and it asks for the event's place in that
recipient's order. Then it writes one delivery row per (event, device) pair.
All of it is durable before the service answers 202.

### Where the deduplication and ordering live

- `deliveries` has a primary key on `(event_id, token)`, so a retry cannot
  write a second row. The schema is what holds the duplicate rate at 0.

- `events` has a primary key on `event_id`, so a repeated `/notify` is the same
  event: one row, one fan-out, one place in the order.

- Every delivery row carries the event's place in its recipient's order, and
  the claim hands a worker only the rows whose earlier events for that
  recipient are finished. Priority orders the rows that pass the gate; it never
  jumps a recipient's earlier open events. The gate is a `NOT EXISTS` inside
  the claim's own statement, so two workers cannot disagree about it.

- The claim takes its rows with `FOR UPDATE SKIP LOCKED`, so workers take
  different rows and never the same one, and the order is total: priority
  first, then arrival (when the event was accepted), then position, then token.


```mermaid
erDiagram
    devices }o--o{ events : "user_id = recipient_user_id, by string"
    devices ||--o{ deliveries : "token, by string"
    events ||--o{ deliveries : "event_id, foreign key"
    recipient_positions ||--o{ events : "recipient_user_id, by string"
    recipient_positions ||--o{ deliveries : "recipient_user_id, by string"
```

### The workers and the claim

A worker takes a batch of rows and pushes them, one push per (event, device)
pair, and the provider's answer decides what the row does next. The devices of
one event run in parallel, and so do events for different recipients; a
recipient's events go out one at a time, which is the ordering promise. The
claim is bounded and runs on its own pool, so a busy delivery path cannot take
the connections the ingest path needs for its 2 s deadline.

```mermaid
flowchart TD
    cand["a delivery row"] --> st{"state is pending?"}
    st -->|"no"| skip["not eligible"]
    st -->|"yes"| due{"next_attempt_at has passed?"}
    due -->|"no"| skip
    due -->|"yes"| bar{"every earlier position<br/>for this recipient terminal?"}
    bar -->|"no"| skip
    bar -->|"yes"| ord["order by priority, arrival, position, token"]
    ord --> claim["claim: sending, attempts + 1"]
```

### What the provider answers

A delivery row is one event aimed at one device, and it moves like this:

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> sending: claimed
    pending --> cancelled: device removed
    pending --> delivered: the provider confirmed it
    sending --> delivered: 202, or the provider confirmed it
    sending --> expired: 410
    sending --> failed: 400, or the budget is spent
    sending --> pending: retry scheduled
    sending --> delivered: recovery, the ledger says accepted
    sending --> pending: recovery, the ledger says not accepted
    delivered --> [*]
    expired --> [*]
    failed --> [*]
    cancelled --> [*]
```

`delivered`, `expired`, `failed` and `cancelled` are terminal, and a terminal
row releases the recipient's gate, so the next event for that recipient is not
held behind it.

| Provider response | What we do |
|---|---|
| 202 | the row is `delivered` |
| 410 Gone | the device goes out of service and its deliveries end `expired`; the event still reaches the user's other devices |
| 429 | wait the provider's `Retry-After`, then retry |
| 500, 503 | back off, then retry |
| 400 | the request is wrong, so the row fails and is not tried again |
| no answer | the pair waits the provider's window before it is tried again, because the provider may have taken it |

### Some corner cases

- **A device.** A removal answers 204 whatever it found: it cancels the pending
  deliveries for that token and leaves the in-flight one alone, because an
  attempt at the gateway cannot be rolled back.

- **A crash.** The rows a worker held are `sending` when the process dies. The
  next start reads them before any worker claims them, waits the provider's
  window and reads the provider's attempt log: a pair the provider took is
  `delivered`, the rest go back to `pending`, or `failed` if their attempts
  were spent.

> For a closer look at each capability, [diagrams/](diagrams/) holds sequence
> and state diagrams for the device registry, event ingestion and delivery.

## The endpoints

| Method | Path | What it does |
|---|---|---|
| `POST` | `/notify` | take an event, fan it out to that recipient's devices, answer 202 |
| `POST` | `/devices` | register a token for a user, answer 201; idempotent for the same user, 409 for another |
| `DELETE` | `/devices/{token}` | take a device out of service; 204 whatever the device was |
| `POST` | `/devices/confirm` | the provider's delivery confirmation for one pair; a delivered status marks the pair delivered, and the answer is 202 |
| `GET` | `/events/{event_id}` | what happened to one event, and every push it made |
| `GET` | `/metrics` | the counters, gauges and histograms |

## Observability

`GET /metrics` answers in the Prometheus exposition format, so it is text
rather than JSON. It carries, among others, the requests, the pushes by
outcome, the retries by reason, the queue (its depth and the oldest open row),
and the time a pair takes from acceptance to the provider's answer.

`GET /events/{event_id}` answers with the event and one entry per device: its
state, attempts, the provider's last status and when it was delivered.

```bash
# every counter, gauge and histogram the service keeps
curl -s http://localhost:8080/metrics

# one event from a run, and every push it made
curl -s http://localhost:8080/events/evt_abc123
```
