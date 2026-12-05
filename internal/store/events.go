package store

import (
	"context"
	"database/sql"
	"errors"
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
