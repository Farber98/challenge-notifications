# Submission, Robust Mobile Notifications

- **Your name:** Juan Farber
- **Email:** juanfarberjob@gmail.com
- **Link to your fork or solution:** https://github.com/Farber98/challenge-notifications

How the service works, its endpoints and its observability are documented in
[README.md](README.md).

## Stack

**Go**, for one static binary and a standard library that covers the HTTP
server, the concurrency and the logging. Three external dependencies, each
with one job: **goose** for the migrations, **pgx** as the Postgres driver, and the
**Prometheus** client for the metrics.

**Postgres**, for its locking primitives and its consistency. The queue is
a table: one row per (event, device) pair, and it handles the deduplication,
the ordering, and the hand-off from the ingest path to the delivery path.

## Tradeoffs

1. **Correctness over latency.** A lot of small decisions point the
   same way:

   - `/notify` answers only after the event is durable, so a crash cannot lose
     an event we already took.

   - The claim hands a worker only the rows at the head of their recipient's
     queue: a recipient's events go out one at a time, while the same event's
     devices and other recipients' events go out in parallel.

   - A priority event jumps the queue, but never past its own recipient's
     earlier events.

   - A push we never heard back waits the provider's window before it is tried
     again, because the provider may have taken it.

   - After a crash the service waits that same window and reads the provider's
     log to settle the rows that were in flight.

   - A 5xx backs off, and a 429 waits the gateway's own delay.

   What that buys is a delivery rate of 100 %, no pair delivered twice and no
   event delivered out of order.

2. **All the state is in the database.** The application is stateless:
   the order, the devices, the attempts and the retries are all durable rows.
   A crash leaves the rows behind, and the state does not die with a process.
   This shape creates room for future scaling and decoupling with ease.

3. **The service has to keep making progress.** Two paths share one database,
   and neither may starve the other. The delivery path's claims can take every
   connection there is, so under a burst the ingest path's deadline would
   expire, and a refused notify is a lost event. Each path gets a pool of its
   own, and both can always make progress. This is a throughput guarantee.

   The delivery pool's connections are also told never to plan a nested loop,
   because the claim must not be planned by the table's statistics. Those
   statistics are a picture of the table, refreshed now and then by autovacuum,
   and a queue that has drained looks empty in it. So a burst, which fills the queue,
   is planned as if it were still empty, and the plan it picks checks every waiting
   delivery against each other. That introduces higher latency that makes the whole
   queue move slower on bursts and produces higher e2e delivery latency until autovacuum
   runs its analyze phase again and the table statistics become fresh again.

## Running it

Python 3.10+ for the gateway and the harness, Go 1.26 to build the service,
Docker for Postgres. No pip packages.

`make check` runs the unit and integration tests; it also shows the service's
dependencies work: Go, the vendored modules and Postgres.

### With the harness in eval/

Each scenario brings up its own clean stack, runs one profile, and tears it
down: the database is wiped and the gateway's in-memory state goes with the
process. What stays is the evidence in `.run/`: `grade-<profile>.txt` is the
harness's five second scorecard for that profile with the drained scorecard
appended, `stats-<profile>.json` is the provider's log the drained scorecard
is scored from, and `service.log` and `gateway.log` are the last run's own
logs.

Run the graded shape: 10,000 events at 100 rps across 500 users.

```bash
make scenario SCENARIO=baseline GRADE_ARGS="--events 10000 --rps 100 --users 500"
```

Run the adversarial profile, the gateway failing a third of its pushes and dropping a tenth:

```bash
make scenario SCENARIO=adversarial
```

The first scorecard is the harness's own, read five seconds after the last
event, so it can read lower while pushes are still in flight; the second is
the same harness scoring the provider's log once the queue has drained. A
good run ends at a **delivery rate of 100 % and a duplicate rate of 0.00 %**.

The crash test kills the service with `SIGKILL` in the middle of the run and
brings it back. The harness counts the notifies that arrive while it is down
under "errored (no resp)".

```bash
make crash SCENARIO=baseline GRADE_ARGS="--events 10000 --rps 100 --users 500" KILL_AT=30
```

### With your own harness

Bring the stack up and leave it up: the database, the mock gateway on :9000,
the service on :8080, and the devices. Then point your harness at
`http://localhost:8080`.

```bash
make ready
```

`make ready` wipes the database and registers one to three devices for each of
`user_0001` to `user_0500`. If your harness registers its own devices, bring
the stack up without them, or every event fans out to both token sets:

```bash
make clean && make up
```

If your harness kills the service mid-run, bring it back on its own. The
gateway is not touched this way, so the provider's log survives and we can
evidence the crash.

```bash
make service
```

## Reported metrics

The harness in `eval/`, at the graded shape (10,000 events across 500 users,
one to three devices each), once the queue drains:

- **Delivery rate on the harness:** 100 %
- **Duplicate rate:** 0 %
- **Ordering violations:** 0
- **Latency p50 / p95 / p99:** 7ms / 9ms / 11ms
- **Behavior under hard kill + restart:** every event the service had accepted was
  delivered exactly once after the restart; the events that arrived
  while our single service instance was down got no answer.

The evidence for these numbers is in `.run/`, described above under Running it.

**Note:** We changed [`eval/run.py`](https://github.com/Farber98/challenge-notifications/commit/302bbb0daf233dede0934288d53e33c5d659d7f9) in two places:
- the delivery rate leaves out the pairs whose token the provider expired,
because that device is gone and the event can never reach it ([a rule in the
challenge](https://github.com/Teton-ai/careers-challenge-notifications/blob/be3daba56b6f02e969b27da2462dc11e162a3e7b/README.md?plain=1#L73)
that the eval ignored).
- The adversarial reminder is commented out, because the gateway already runs with
those knobs and was misleading.

## With another week

1. **The biggest wins are not on our side.** When a push gets no answer,
   we cannot ask whether it landed, and we cannot send it again without
   risking a duplicate. The provider should close both.

   - A status endpoint for one push, the way a payment provider has one, would
     close the first gap. We would ask about one pair instead of reading the
     provider's whole log, so an unanswered push is settled by asking rather
     than by waiting out the window, and a crash settles its rows in seconds.

   - An idempotency key, would close the second. A retry would be the same push,
     so we would not wait to find out whether the first one landed: a dropped
     push costs one timeout instead of the provider's whole window.

   This would lower e2e latency considerably and remove complexity on delivery path.

2. **What is left on our side.**

   - Refactor and tune the workers: from polling to streaming, and from one
     batch at a time to work in flight. A worker should receive the work and
     perform it efficiently. Today, workers waste cycles by checking if there's
     work to do, when there's none. Also, a slow push leaves a worker with free
     slots, and it cannot pick up new work until that push gives up.

   - Improve security by putting auth and rate limiting in front of the APIs,
     and keeping the device tokens behind internal uuids if we consider them
     PII. Also defining shapes of fields would be needed. Today, several of
     them are unknown and we are not performing validations (eg. token, user_id).

   - Run more than one instance, so the service stays up while one of them
     restarts and we don't stop ingestion.