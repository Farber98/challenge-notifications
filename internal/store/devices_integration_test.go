//go:build integration

package store_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/Farber98/challenge-notifications/internal/store"
)

func TestRegisterDeviceCreatesTheDevice(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := testDB(t)
	devices := store.New(db)

	device, err := devices.RegisterDevice(ctx, "user_1", "tok_a", "ios")
	if err != nil {
		t.Fatalf("RegisterDevice: %v", err)
	}
	if device.Token != "tok_a" || device.UserID != "user_1" || device.Platform != "ios" {
		t.Errorf("device = %+v, want the values we registered", device)
	}
	if device.State != store.DeviceActive {
		t.Errorf("state = %q, want %q", device.State, store.DeviceActive)
	}
	// On a create the two timestamps are the same statement, so a client
	// can tell a create from a confirm.
	if !device.CreatedAt.Equal(device.UpdatedAt) {
		t.Errorf("created_at = %v, updated_at = %v, want them equal on a create",
			device.CreatedAt, device.UpdatedAt)
	}

	active := activeDevices(t, db, "user_1")
	if len(active) != 1 || active[0] != "tok_a" {
		t.Errorf("fan-out set = %v, want the new token", active)
	}
}

// The token is the identity: the database keeps it exactly as it arrived.
func TestRegisterDeviceStoresTheTokenByteIdentical(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := testDB(t)
	devices := store.New(db)

	const token = "  MiXeD  "
	device, err := devices.RegisterDevice(ctx, "user_1", token, "ios")
	if err != nil {
		t.Fatalf("RegisterDevice: %v", err)
	}
	if device.Token != token {
		t.Errorf("token = %q, want it byte-identical", device.Token)
	}

	var stored string
	if err := db.QueryRowContext(ctx, `SELECT token FROM devices WHERE token = $1`, token).Scan(&stored); err != nil {
		t.Fatalf("reading the token back: %v", err)
	}
	if stored != token {
		t.Errorf("stored token = %q, want it byte-identical", stored)
	}
}

func TestRegisterDeviceTwiceKeepsOneDevice(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := testDB(t)
	devices := store.New(db)

	first, err := devices.RegisterDevice(ctx, "user_1", "tok_a", "ios")
	if err != nil {
		t.Fatalf("first RegisterDevice: %v", err)
	}
	second, err := devices.RegisterDevice(ctx, "user_1", "tok_a", "android")
	if err != nil {
		t.Fatalf("second RegisterDevice: %v", err)
	}

	if got := countDevices(t, db); got != 1 {
		t.Errorf("devices = %d, want 1", got)
	}
	if second.Platform != "android" {
		t.Errorf("platform = %q, want the second registration to win", second.Platform)
	}
	if !second.CreatedAt.Equal(first.CreatedAt) {
		t.Errorf("created_at = %v, want the original %v", second.CreatedAt, first.CreatedAt)
	}
}

func TestRegisterDeviceRefusesAnotherUser(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"active", "removed"} {
		t.Run(state, func(t *testing.T) {
			ctx := context.Background()
			db := testDB(t)
			devices := store.New(db)

			if _, err := devices.RegisterDevice(ctx, "user_1", "tok_a", "ios"); err != nil {
				t.Fatalf("RegisterDevice: %v", err)
			}
			if state == "removed" {
				remove(t, db, "tok_a")
			}

			_, err := devices.RegisterDevice(ctx, "user_2", "tok_a", "ios")
			if !errors.Is(err, store.ErrConflict) {
				t.Fatalf("err = %v, want ErrConflict", err)
			}

			var owner string
			if err := db.QueryRowContext(ctx, `SELECT user_id FROM devices WHERE token = 'tok_a'`).Scan(&owner); err != nil {
				t.Fatalf("reading the owner: %v", err)
			}
			if owner != "user_1" {
				t.Errorf("owner = %q, want user_1", owner)
			}
		})
	}
}

func TestRegisterDeviceEightUsersOneToken(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := testDB(t)
	devices := store.New(db)

	var wg sync.WaitGroup
	var mu sync.Mutex
	var created, conflicts int

	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := devices.RegisterDevice(ctx, fmt.Sprintf("user_%d", i), "shared_token", "ios")
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				created++
			case errors.Is(err, store.ErrConflict):
				conflicts++
			default:
				t.Errorf("unexpected error: %v", err)
			}
		}(i)
	}
	wg.Wait()

	if created != 1 || conflicts != 7 {
		t.Errorf("created = %d, conflicts = %d, want 1 and 7", created, conflicts)
	}
	if got := countDevices(t, db); got != 1 {
		t.Errorf("devices = %d, want 1", got)
	}
}

func TestRemovedDeviceIsNotInTheFanOutSet(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := testDB(t)
	devices := store.New(db)

	if _, err := devices.RegisterDevice(ctx, "user_1", "tok_a", "ios"); err != nil {
		t.Fatalf("RegisterDevice: %v", err)
	}
	remove(t, db, "tok_a")

	active := activeDevices(t, db, "user_1")
	if len(active) != 0 {
		t.Errorf("fan-out set = %v, want it empty", active)
	}
}

func TestRegisterDeviceRevivesARemovedDevice(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := testDB(t)
	devices := store.New(db)

	first, err := devices.RegisterDevice(ctx, "user_1", "tok_a", "ios")
	if err != nil {
		t.Fatalf("first RegisterDevice: %v", err)
	}
	remove(t, db, "tok_a")

	again, err := devices.RegisterDevice(ctx, "user_1", "tok_a", "ios")
	if err != nil {
		t.Fatalf("second RegisterDevice: %v", err)
	}
	if again.State != store.DeviceActive {
		t.Errorf("state = %q, want %q", again.State, store.DeviceActive)
	}
	if !again.CreatedAt.Equal(first.CreatedAt) {
		t.Errorf("created_at = %v, want the original %v", again.CreatedAt, first.CreatedAt)
	}

	active := activeDevices(t, db, "user_1")
	if len(active) != 1 || active[0] != "tok_a" {
		t.Errorf("fan-out set = %v, want the revived token", active)
	}
}

// activeDevices returns the tokens the fan-out set holds for a user. The
// query is written out here rather than called, so the store carries no
// method with no caller.
func activeDevices(t *testing.T, db *sql.DB, userID string) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT token FROM devices WHERE user_id = $1 AND state = 'active' ORDER BY token`, userID)
	if err != nil {
		t.Fatalf("reading the fan-out set: %v", err)
	}
	defer rows.Close()

	var tokens []string
	for rows.Next() {
		var token string
		if err := rows.Scan(&token); err != nil {
			t.Fatalf("scanning the fan-out set: %v", err)
		}
		tokens = append(tokens, token)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading the fan-out set: %v", err)
	}
	return tokens
}

// remove marks a device removed without going through the service, which
// has no removal path yet.
func remove(t *testing.T, db *sql.DB, token string) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(),
		`UPDATE devices SET state = 'removed' WHERE token = $1`, token); err != nil {
		t.Fatalf("removing the device: %v", err)
	}
}

// countDevices counts every row in the devices table.
func countDevices(t *testing.T, db *sql.DB) int {
	t.Helper()
	var n int
	if err := db.QueryRowContext(context.Background(), `SELECT count(*) FROM devices`).Scan(&n); err != nil {
		t.Fatalf("counting devices: %v", err)
	}
	return n
}
