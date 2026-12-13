package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// Event is one row of the events table.
type Event struct {
	EventID         string
	RecipientUserID string
	Title           string
	Body            string
	Priority        string
	OccurredAt      string
}

// The lane an event waits in. The column holds one of these two values, and
// the table's check constraint refuses anything else.
const (
	PriorityHigh   = "high"
	PriorityNormal = "normal"
)

// AcceptResult says what the ingestion did.
type AcceptResult struct {
	Stored  bool // the event was written by this call; false means it was a repeat
	Targets int  // the devices the event was aimed at
}

// AcceptEvent stores an event, its place in the recipient's order and its
// deliveries, in one transaction.
func (s *Store) AcceptEvent(ctx context.Context, ev Event) (AcceptResult, error) {
	var result AcceptResult
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		stored, err := s.insertEvent(ctx, tx, ev)
		if err != nil {
			return err
		}
		if !stored {
			return nil // a repeat: the event is already stored
		}
		result.Stored = true

		position, err := s.nextPosition(ctx, tx, ev.RecipientUserID)
		if err != nil {
			return err
		}
		targets, err := s.insertDeliveries(ctx, tx, ev.EventID, ev.RecipientUserID, position)
		if err != nil {
			return err
		}
		result.Targets = targets
		return nil
	})
	if err != nil {
		return AcceptResult{}, err
	}
	return result, nil
}

// insertEvent stores the event and reports whether it was new. The insert is
// conditional, so the database decides create versus repeat, and a repeat
// costs one statement.
func (s *Store) insertEvent(ctx context.Context, tx *sql.Tx, ev Event) (bool, error) {
	const query = `
	INSERT INTO events (event_id, recipient_user_id, title, body, priority, occurred_at, created_at)
	VALUES ($1, $2, $3, $4, $5, $6, now())
	ON CONFLICT (event_id) DO NOTHING
	RETURNING event_id;`

	var eventID string
	err := tx.QueryRowContext(ctx, query,
		ev.EventID, ev.RecipientUserID, ev.Title, ev.Body, ev.Priority, ev.OccurredAt).
		Scan(&eventID)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// ErrNotFound means the service does not have the event.
var ErrNotFound = errors.New("event not found")

// EventTrace is what happened to one event: the event, and what happened to
// each push it was aimed at.
//
// It is a projection and not a row: the event row carries no accepted time,
// because the database fills that column and the accept path never reads it
// back.
type EventTrace struct {
	EventID         string
	RecipientUserID string
	Title           string
	Body            string
	Priority        string
	OccurredAt      string
	AcceptedAt      time.Time
	Deliveries      []DeliveryTrace
}

// Trace answers what happened to one event and to each push it was aimed at.
//
// An event the service does not have is ErrNotFound, so the caller can tell
// it from an event that has no deliveries.
func (s *Store) Trace(ctx context.Context, eventID string) (EventTrace, error) {
	// One statement, so the answer is one snapshot: the event and its
	// deliveries cannot come from two moments.
	const query = `
	SELECT e.event_id, e.recipient_user_id, e.title, e.body, e.priority,
	       e.occurred_at, e.created_at,
	       d.token, d.state, d.attempts, d.last_status, d.delivered_at, d.updated_at
	FROM events e
	LEFT JOIN deliveries d ON d.event_id = e.event_id
	WHERE e.event_id = $1
	ORDER BY d.token;`

	rows, err := s.db.QueryContext(ctx, query, eventID)
	if err != nil {
		return EventTrace{}, err
	}
	defer rows.Close()

	var trace EventTrace
	found := false
	for rows.Next() {
		// The delivery columns are null when the event has no delivery: the
		// left join keeps the event and leaves the rest empty.
		var (
			token       sql.NullString
			state       sql.NullString
			attempts    sql.NullInt64
			lastStatus  sql.NullInt64
			deliveredAt sql.NullTime
			updatedAt   sql.NullTime
		)
		if err := rows.Scan(&trace.EventID, &trace.RecipientUserID, &trace.Title,
			&trace.Body, &trace.Priority, &trace.OccurredAt, &trace.AcceptedAt,
			&token, &state, &attempts, &lastStatus, &deliveredAt, &updatedAt); err != nil {
			return EventTrace{}, err
		}
		found = true
		if !token.Valid {
			continue
		}
		delivery := DeliveryTrace{
			Token:     token.String,
			State:     DeliveryState(state.String),
			Attempts:  int(attempts.Int64),
			UpdatedAt: updatedAt.Time,
		}
		if lastStatus.Valid {
			status := int(lastStatus.Int64)
			delivery.LastStatus = &status
		}
		if deliveredAt.Valid {
			moment := deliveredAt.Time
			delivery.DeliveredAt = &moment
		}
		trace.Deliveries = append(trace.Deliveries, delivery)
	}
	if err := rows.Err(); err != nil {
		return EventTrace{}, err
	}
	if !found {
		return EventTrace{}, ErrNotFound
	}
	return trace, nil
}
