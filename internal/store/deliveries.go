package store

import (
	"context"
	"database/sql"
)

// insertDeliveries writes one delivery row per device the recipient had in
// service, and reports how many. The pair is the primary key, so a second
// row for one event and one device cannot be written.
func (s *Store) insertDeliveries(ctx context.Context, tx *sql.Tx, eventID, recipient string, position int64) (int, error) {
	// One statement, so the set cannot be read one way and written another.
	// The set is what was in service when this statement ran.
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
