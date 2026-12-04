package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// Device is one row of the devices table.
type Device struct {
	Token     string
	UserID    string
	Platform  string
	State     DeviceState
	CreatedAt time.Time
	UpdatedAt time.Time
}

// DeviceState says whether a device is in service.
type DeviceState string

const (
	DeviceActive  DeviceState = "active"
	DeviceRemoved DeviceState = "removed"
)

// ErrConflict means the token already belongs to another user.
var ErrConflict = errors.New("device token is registered to another user")

// RegisterDevice binds a token to a user. It returns ErrConflict when the
// token belongs to somebody else.
func (s *Store) RegisterDevice(ctx context.Context, userID, token, platform string) (Device, error) {
	// The upsert updates only when the existing row has the same user_id, so
	// another owner means the WHERE fails and the statement returns zero rows.
	// Zero rows is the conflict.
	//
	// created_at is missing from SET on purpose: a re-register keeps the first
	// registration time.
	//
	// RETURNING gives us the stored row, so the response needs no second read.
	const query = `
	INSERT INTO devices (token, user_id, platform, state, created_at, updated_at)
	VALUES ($1, $2, $3, 'active', now(), now())
	ON CONFLICT (token) DO UPDATE
		SET platform  = EXCLUDED.platform,
			state      = 'active',
			updated_at = now()
		WHERE devices.user_id = EXCLUDED.user_id
	RETURNING token, user_id, platform, state, created_at, updated_at;`

	var device Device
	err := s.db.QueryRowContext(ctx, query, token, userID, platform).
		Scan(&device.Token, &device.UserID, &device.Platform, &device.State,
			&device.CreatedAt, &device.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Device{}, ErrConflict
	}
	if err != nil {
		return Device{}, err
	}
	return device, nil
}

// RemoveDevice withdraws a token from service. It is a soft delete: the row
// stays, so a device that was withdrawn can still be found.
func (s *Store) RemoveDevice(ctx context.Context, token string) error {
	// The condition is the idempotence: a removed device is not written
	// again. No read before the write, so a concurrent registration cannot
	// sneak a revive in between.
	const query = `
	UPDATE devices SET state = 'removed', updated_at = now()
	WHERE token = $1 AND state = 'active';`

	_, err := s.db.ExecContext(ctx, query, token)
	return err
}
