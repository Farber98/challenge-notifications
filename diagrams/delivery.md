# Delivery diagrams

The claim gate ("which row may be dispatched now") and the delivery states are
drawn in the README: [the workers and the claim](../README.md#the-workers-and-the-claim)
and [what the provider answers](../README.md#what-the-provider-answers).

## Push one device

```mermaid
sequenceDiagram
    participant W as internal/delivery
    participant H as internal/httpapi
    participant S as internal/store
    participant P as Postgres
    participant G as Push gateway

    W->>S: Claim(limit)
    Note over S,P: one statement: eligible rows become sending
    S->>P: UPDATE deliveries SET state = 'sending' ... SKIP LOCKED
    P-->>S: the claimed rows
    S-->>W: []ClaimedDelivery
    W->>G: POST /push
    G-->>W: 202
    W->>S: Record(event_id, token, delivered, 202)
    S->>P: UPDATE deliveries SET state = 'delivered'
    G->>H: POST /devices/confirm
    H->>W: Confirm(event_id, token, delivered_at)
    W->>S: Confirm(event_id, token, delivered_at)
    S->>P: UPDATE deliveries SET delivered_at = $3
```

## What a gateway response means

```mermaid
flowchart TD
    push["POST /push"] --> resp{"the response"}
    resp -->|"202"| delivered["delivered, terminal"]
    resp -->|"410"| expire["remove the device,<br/>its deliveries expired, terminal"]
    resp -->|"429"| wait["pending, next_attempt_at = now + Retry-After"]
    resp -->|"400"| failed["failed, terminal"]
    resp -->|"5xx"| spent{"attempts spent?"}
    spent -->|"no"| back["pending, next_attempt_at = now + backoff"]
    spent -->|"yes"| failed
    resp -->|"no answer: the client gave up or the connection broke"| timeout{"attempts spent?"}
    timeout -->|"no"| window["pending, next_attempt_at = push + provider window"]
    timeout -->|"yes"| failed
```

## What the service does after a crash

```mermaid
sequenceDiagram
    participant M as cmd/teton
    participant D as internal/delivery
    participant S as internal/store
    participant G as Push gateway

    M->>D: Open(ctx)
    D->>S: ListSending()
    S-->>D: the rows a crash left open
    D-->>M: the open rows
    M->>D: Run(ctx)
    M->>D: Recover(ctx, open, window)
    Note over D: the workers claim the pending rows, the gate holds the recipients with an open row
    Note over D: the recovery waits the provider's window, so a push it took is in the log
    D->>G: GET /_stats
    G-->>D: the attempts the provider has seen
    Note over D: an accepted pair is delivered, a spent budget fails, the rest go back to pending
    D->>S: Record(event_id, token, state, status)
```
