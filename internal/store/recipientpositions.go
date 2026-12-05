package store

import (
	"context"
	"database/sql"
)

// nextPosition takes the next place in the recipient's order. The row's lock
// is held until the transaction commits, so one recipient's events are placed
// and committed in the order they arrived.
func (s *Store) nextPosition(ctx context.Context, tx *sql.Tx, recipient string) (int64, error) {
	// This needs the default isolation level, READ COMMITTED: under
	// REPEATABLE READ a concurrent ingestion would fail with a serialization error.
	const query = `
	INSERT INTO recipient_positions (recipient_user_id, last_position)
	VALUES ($1, 1)
	ON CONFLICT (recipient_user_id) DO UPDATE
		SET last_position = recipient_positions.last_position + 1
	RETURNING last_position;`

	var position int64
	err := tx.QueryRowContext(ctx, query, recipient).Scan(&position)
	return position, err
}
