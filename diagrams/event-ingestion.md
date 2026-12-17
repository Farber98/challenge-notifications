# Event ingestion diagrams

## Accept an event

```mermaid
sequenceDiagram
    participant C as Client
    participant H as internal/httpapi
    participant N as internal/ingestion
    participant S as internal/store
    participant P as Postgres

    C->>H: POST /notify {event_id, recipient_user_id, priority}
    H->>N: Accept(ctx, event)
    Note over N: the priority becomes a lane
    Note over N: the store call carries a 2s deadline
    N->>S: AcceptEvent(event)
    Note over S,P: one transaction
    S->>P: INSERT INTO events ON CONFLICT DO NOTHING
    alt the event is new
        P-->>S: the row
        S->>P: INSERT INTO recipient_positions RETURNING last_position
        Note over S,P: the recipient's row is locked, so one recipient's events are placed in order
        P-->>S: the place
        S->>P: INSERT INTO deliveries SELECT ... FROM devices
        P-->>S: the delivery rows
    else the event is already stored
        P-->>S: zero rows
    end
    S->>P: COMMIT
    P-->>S: committed
    S-->>N: AcceptResult
    N-->>H: nil
    H-->>C: 202
```

## Fan an event out to devices

```mermaid
flowchart TD
    A["the event is accepted"] --> B{"the recipient has active devices?"}
    B -->|"yes"| C["one delivery row per device"]
    B -->|"no"| D["no delivery row"]
    C --> E["the target set is frozen"]
    D --> F["the event is reported"]
    E --> G["the answer is 202"]
    F --> G
```
