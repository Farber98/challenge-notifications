# Device registry diagrams

## Register a device token

```mermaid
sequenceDiagram
    participant C as Client
    participant H as internal/httpapi
    participant R as internal/deviceregistry
    participant S as internal/store
    participant P as Postgres

    C->>H: POST /devices {user_id, token, platform}
    H->>R: Register(ctx, user_id, token, platform)
    R->>S: RegisterDevice(ctx, user_id, token, platform)
    S->>P: INSERT ... ON CONFLICT DO UPDATE WHERE user_id matches
    alt row returned
        P-->>S: device row
        S-->>R: device row
        R-->>H: device row
        H-->>C: 201 {state, created_at, updated_at}
    else no row returned
        P-->>S: zero rows
        S-->>R: store.ErrConflict
        R-->>H: deviceregistry.ErrConflict
        H-->>C: 409 device_token_conflict
    end
```

## Remove a device token

```mermaid
sequenceDiagram
    participant C as Client
    participant H as internal/httpapi
    participant R as internal/deviceregistry
    participant S as internal/store
    participant P as Postgres

    C->>H: DELETE /devices/{token}
    H->>R: Remove(ctx, token)
    R->>S: RemoveDevice(ctx, token)
    Note over S,P: one transaction
    S->>P: UPDATE devices SET state = 'removed' WHERE token = $1 AND state = 'active'
    P-->>S: zero rows, or one row
    S->>P: UPDATE deliveries SET state = 'cancelled' WHERE token = $1 AND state = 'pending'
    P-->>S: the transaction commits
    S-->>R: nil
    R-->>H: nil
    H-->>C: 204, no body
    Note over H,P: The count of rows does not change the answer: a device that was already removed, or was never registered, answers 204 as well.
```

## Device states

```mermaid
stateDiagram-v2
    [*] --> active: register, new device
    active --> active: re-register, same user,<br/>idempotent, no new row, platform overwritten
    removed --> active: re-register, same user, revive
    active --> removed: remove
    removed --> removed: remove again, idempotent, no write
    active --> removed: provider 410, deliveries terminal expired
    note right of active
        Register for another user is refused with 409.
        The row stays with its owner.
    end note
```
