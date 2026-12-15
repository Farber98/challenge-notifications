package store

import (
	"context"
	"database/sql"
	"time"
)

// DeliveryState says where a delivery is in its life.
type DeliveryState string

const (
	DeliveryPending   DeliveryState = "pending"
	DeliverySending   DeliveryState = "sending"
	DeliveryDelivered DeliveryState = "delivered"
	DeliveryExpired   DeliveryState = "expired"
	DeliveryFailed    DeliveryState = "failed"
	DeliveryCancelled DeliveryState = "cancelled"
)

// Pair is the deliveries key: one event aimed at one device.
type Pair struct {
	EventID string
	Token   string
}

// Status is a provider's status for a push, as a pointer, because a row that
// was never pushed carries none.
func Status(code int) *int { return new(code) }

// SendingDelivery is a delivery in the sending state: a worker claimed it and
// never finished it.
type SendingDelivery struct {
	EventID    string
	Token      string
	Attempts   int
	LastStatus *int
}

// ClaimedDelivery is a claimed delivery with what the push needs, and how long
// the pair has waited for a worker. The age is the database's own difference,
// so a metric that counts from it does not compare two clocks.
//
// The recipient and the position stay in the row: the gate reads them in SQL,
// and nothing outside the statement needs them.
type ClaimedDelivery struct {
	EventID  string
	Token    string
	Attempts int
	Title    string
	Body     string
	Priority string
	Platform string
	Age      time.Duration
}

// DeliveryTrace is a delivery row as the trace of its event reads it.
//
// The status and the moment are pointers, so a pair that was never pushed
// reads as no status, and a push that got no answer reads as the status 0.
type DeliveryTrace struct {
	Token       string
	State       DeliveryState
	Attempts    int
	LastStatus  *int
	DeliveredAt *time.Time
	UpdatedAt   time.Time
}

// insertDeliveries writes one delivery row per device the recipient had in
// service, and reports how many. The pair is the primary key, so a second
// row for one event and one device cannot be written.
func (s *Store) insertDeliveries(ctx context.Context, tx *sql.Tx, eventID, recipient string, position int64) (int, error) {
	// One statement, so a device registered after the accept is not in the
	// target set.
	const query = `
	INSERT INTO deliveries (event_id, token, recipient_user_id, position)
	SELECT $1, token, $2, $3
	FROM devices
	WHERE user_id = $2 AND state = 'active';`

	res, err := tx.ExecContext(ctx, query, eventID, recipient, position)
	if err != nil {
		return 0, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	return int(affected), nil
}

// Claim takes the rows a worker may dispatch now. It moves them to sending
// and returns them, so two workers never take the same row.
func (s *Store) Claim(ctx context.Context, limit int) ([]ClaimedDelivery, error) {
	// One statement, so the rows that may go out and the rows that move are
	// the same set: a row is chosen, locked and marked in one go.
	const query = `
	WITH eligible AS (
	    SELECT d.event_id, d.token, e.title, e.body, e.priority, dv.platform,
	           EXTRACT(EPOCH FROM now() - e.created_at) AS age
	    FROM deliveries d
	    JOIN events e ON e.event_id = d.event_id
	    JOIN devices dv ON dv.token = d.token
	    WHERE d.state = 'pending' AND d.next_attempt_at <= now()
	      -- the ordering gate: no earlier event for this recipient is still
	      -- open, so a row is eligible only at its recipient's head
	      AND NOT EXISTS (SELECT 1 FROM deliveries earlier
	                      WHERE earlier.recipient_user_id = d.recipient_user_id
	                        AND earlier.position < d.position
	                        AND earlier.state IN ('pending','sending'))
	      -- high first, then the arrival, then the position and the token:
	      -- the last two make the order total, so two workers never disagree
	      ORDER BY (e.priority = 'high') DESC, e.created_at, d.position, d.token
	    LIMIT $1
	      -- lock the rows we chose so nobody else takes them; OF d leaves the
	      -- joined rows alone, and SKIP LOCKED steps over a row another worker
	      -- holds instead of waiting for it
	    FOR UPDATE OF d SKIP LOCKED
	)
	UPDATE deliveries
	-- the attempt is charged by the claim, so a crash cannot reset the budget
	SET state = 'sending', attempts = attempts + 1, updated_at = now()
	FROM eligible
	WHERE deliveries.event_id = eligible.event_id AND deliveries.token = eligible.token
	RETURNING deliveries.event_id, deliveries.token, deliveries.attempts,
	          eligible.title, eligible.body, eligible.priority, eligible.platform,
	          eligible.age;`

	rows, err := s.db.QueryContext(ctx, query, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var claimed []ClaimedDelivery
	for rows.Next() {
		var c ClaimedDelivery
		var age float64
		if err := rows.Scan(&c.EventID, &c.Token, &c.Attempts,
			&c.Title, &c.Body, &c.Priority, &c.Platform, &age); err != nil {
			return nil, err
		}
		c.Age = time.Duration(age * float64(time.Second))
		claimed = append(claimed, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return claimed, nil
}

// ListSending returns the rows in the sending state.
//
// shortcut: this read must happen before the workers start. It takes every
// sending row, and a row a live worker holds is sending too, so a later read
// would hand the recovery a row the workers are pushing. Upgrade to an owner
// column and a lease when a sweep or a second instance needs it.
func (s *Store) ListSending(ctx context.Context) ([]SendingDelivery, error) {
	// One statement, so the rows the recovery holds are the rows the
	// workers cannot claim: only a pending row is claimable.
	//
	// The status is read as it is, not flattened to a zero.
	const query = `
	SELECT event_id, token, attempts, last_status
	FROM deliveries WHERE state = 'sending';`

	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var open []SendingDelivery
	for rows.Next() {
		var d SendingDelivery
		if err := rows.Scan(&d.EventID, &d.Token, &d.Attempts, &d.LastStatus); err != nil {
			return nil, err
		}
		open = append(open, d)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return open, nil
}

// Record writes the outcome of one attempt. It reports whether it wrote a
// row: a row that already moved on is not written again.
//
// A confirmed pair stays delivered: the provider's confirmation ends the row,
// and a timeout's outcome write arrives after it.
//
// The status is a pointer: nil writes no status.
func (s *Store) Record(ctx context.Context, eventID, token string, state DeliveryState, nextAttemptAt time.Time, lastStatus *int) (bool, error) {
	// The guard is what makes a late write harmless: only a row that is
	// still sending takes the outcome.
	const query = `
	UPDATE deliveries
	SET state = CASE WHEN delivered_at IS NOT NULL THEN 'delivered' ELSE $3 END,
	    next_attempt_at = $4, last_status = $5, updated_at = now()
	WHERE event_id = $1 AND token = $2 AND state = 'sending';`

	res, err := s.db.ExecContext(ctx, query, eventID, token, state, nextAttemptAt, lastStatus)
	if err != nil {
		return false, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected > 0, nil
}

// Confirm records the gateway's delivery confirmation for one pair. It
// reports whether it wrote a row: the first confirmation wins.
//
// The confirmation ends a row that is waiting for its next attempt: the
// provider took that push, so the pair is not pushed again.
func (s *Store) Confirm(ctx context.Context, eventID, token string, deliveredAt time.Time) (bool, error) {
	// A confirmation belongs to a pair we pushed: the attempt count says so,
	// and the state cannot, because a row waiting for its next attempt may be
	// one the provider took and never answered for.
	const query = `
	UPDATE deliveries
	SET delivered_at = $3,
	    state = CASE WHEN state = 'pending' THEN 'delivered' ELSE state END,
	    updated_at = now()
	WHERE event_id = $1 AND token = $2
	  AND (state IN ('sending','delivered') OR (state = 'pending' AND attempts > 0))
	  AND delivered_at IS NULL;`

	res, err := s.db.ExecContext(ctx, query, eventID, token, deliveredAt)
	if err != nil {
		return false, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected > 0, nil
}

// CountOpenDeliveries counts the delivery rows that are still open.
func (s *Store) CountOpenDeliveries(ctx context.Context) (int, error) {
	const query = `
	SELECT count(*) FROM deliveries WHERE state IN ('pending','sending');`

	var open int
	if err := s.db.QueryRowContext(ctx, query).Scan(&open); err != nil {
		return 0, err
	}
	return open, nil
}

// OldestOpenDeliveryAge is how long the oldest open delivery row has waited.
//
// The age is the database's own difference, so it does not carry the skew
// between the database's clock and ours.
func (s *Store) OldestOpenDeliveryAge(ctx context.Context) (time.Duration, error) {
	const query = `
	SELECT COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)
	FROM deliveries WHERE state IN ('pending','sending');`

	var seconds float64
	if err := s.db.QueryRowContext(ctx, query).Scan(&seconds); err != nil {
		return 0, err
	}
	return time.Duration(seconds * float64(time.Second)), nil
}

// ExpireDevice takes a token out of service and ends the deliveries it still
// holds, in one transaction.
func (s *Store) ExpireDevice(ctx context.Context, eventID, token string) error {
	return inTx(ctx, s.db, func(tx *sql.Tx) error {
		// The attempt that got the 410 is written first, so it keeps the
		// status the provider answered with.
		const attempt = `
		UPDATE deliveries SET state = 'expired', last_status = 410, updated_at = now()
		WHERE event_id = $1 AND token = $2 AND state = 'sending';`
		if _, err := tx.ExecContext(ctx, attempt, eventID, token); err != nil {
			return err
		}
		// The rest of the token's deliveries are dead too: the provider
		// will refuse them as well.
		const rest = `
		UPDATE deliveries SET state = 'expired', updated_at = now()
		WHERE token = $1 AND state = 'pending';`
		if _, err := tx.ExecContext(ctx, rest, token); err != nil {
			return err
		}
		// The device leaves the fan-out set. The condition makes the
		// statement idempotent: a device an operator already removed stays
		// removed.
		const device = `
		UPDATE devices SET state = 'removed', updated_at = now()
		WHERE token = $1 AND state = 'active';`
		_, err := tx.ExecContext(ctx, device, token)
		return err
	})
}
