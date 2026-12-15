//go:build integration

package store_test

import (
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Farber98/challenge-notifications/internal/store"
	"github.com/Farber98/challenge-notifications/internal/testdb"
)

func TestRegisterDeviceCreatesTheDevice(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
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
	ctx := t.Context()
	db := testdb.New(t)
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
	ctx := t.Context()
	db := testdb.New(t)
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
	if !second.UpdatedAt.After(second.CreatedAt) {
		t.Errorf("updated_at = %v, want the second registration's time", second.UpdatedAt)
	}
}

func TestRegisterDeviceRefusesAnotherUser(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"active", "removed"} {
		t.Run(state, func(t *testing.T) {
			ctx := t.Context()
			db := testdb.New(t)
			devices := store.New(db)

			if _, err := devices.RegisterDevice(ctx, "user_1", "tok_a", "ios"); err != nil {
				t.Fatalf("RegisterDevice: %v", err)
			}
			if state == "removed" {
				if err := devices.RemoveDevice(ctx, "tok_a"); err != nil {
					t.Fatalf("RemoveDevice: %v", err)
				}
			}

			_, err := devices.RegisterDevice(ctx, "user_2", "tok_a", "ios")
			if !errors.Is(err, store.ErrConflict) {
				t.Fatalf("err = %v, want ErrConflict", err)
			}

			var owner string
			if err := db.QueryRowContext(ctx, `SELECT user_id FROM devices WHERE token = $1`, "tok_a").Scan(&owner); err != nil {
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
	ctx := t.Context()
	db := testdb.New(t)
	devices := store.New(db)

	var wg sync.WaitGroup
	var mu sync.Mutex
	var created, conflicts int

	for i := range 8 {
		wg.Go(func() {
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
		})
	}
	wg.Wait()

	if created != 1 || conflicts != 7 {
		t.Errorf("created = %d, conflicts = %d, want 1 and 7", created, conflicts)
	}
	if got := countDevices(t, db); got != 1 {
		t.Errorf("devices = %d, want 1", got)
	}
}

func TestRegisterDeviceRevivesARemovedDevice(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	devices := store.New(db)

	first, err := devices.RegisterDevice(ctx, "user_1", "tok_a", "ios")
	if err != nil {
		t.Fatalf("first RegisterDevice: %v", err)
	}
	if err := devices.RemoveDevice(ctx, "tok_a"); err != nil {
		t.Fatalf("RemoveDevice: %v", err)
	}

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

// A removal withdraws a live device, and the row stays: the evidence that the
// device existed.
func TestRemoveDeviceWithdrawsTheDevice(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	devices := store.New(db)

	if _, err := devices.RegisterDevice(ctx, "user_1", "tok_a", "ios"); err != nil {
		t.Fatalf("RegisterDevice: %v", err)
	}
	if err := devices.RemoveDevice(ctx, "tok_a"); err != nil {
		t.Fatalf("RemoveDevice: %v", err)
	}

	var state string
	if err := db.QueryRowContext(ctx, `SELECT state FROM devices WHERE token = $1`, "tok_a").Scan(&state); err != nil {
		t.Fatalf("reading the device back: %v", err)
	}
	if state != string(store.DeviceRemoved) {
		t.Errorf("state = %q, want %q", state, store.DeviceRemoved)
	}
}

// The removal records its time: it is the last write to the row, and the
// clock carries it.
func TestRemoveDeviceSetsTheRemovalTime(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	devices := store.New(db)

	if _, err := devices.RegisterDevice(ctx, "user_1", "tok_a", "ios"); err != nil {
		t.Fatalf("RegisterDevice: %v", err)
	}
	pinned := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	pinUpdatedAt(t, db, "tok_a", pinned)
	if err := devices.RemoveDevice(ctx, "tok_a"); err != nil {
		t.Fatalf("RemoveDevice: %v", err)
	}

	var updatedAt time.Time
	if err := db.QueryRowContext(ctx, `SELECT updated_at FROM devices WHERE token = $1`, "tok_a").Scan(&updatedAt); err != nil {
		t.Fatalf("reading the device back: %v", err)
	}
	if !updatedAt.After(pinned) {
		t.Errorf("updated_at = %v, want the removal's time", updatedAt)
	}
}

// A device that is already removed is not written again: the row keeps the
// time of the first removal.
func TestRemoveDeviceTwiceWritesNothing(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	devices := store.New(db)

	if _, err := devices.RegisterDevice(ctx, "user_1", "tok_a", "ios"); err != nil {
		t.Fatalf("RegisterDevice: %v", err)
	}
	if err := devices.RemoveDevice(ctx, "tok_a"); err != nil {
		t.Fatalf("first RemoveDevice: %v", err)
	}

	// Pin the clock, so a second write would be visible.
	pinned := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	pinUpdatedAt(t, db, "tok_a", pinned)
	if err := devices.RemoveDevice(ctx, "tok_a"); err != nil {
		t.Fatalf("second RemoveDevice: %v", err)
	}

	var updatedAt time.Time
	if err := db.QueryRowContext(ctx, `SELECT updated_at FROM devices WHERE token = $1`, "tok_a").Scan(&updatedAt); err != nil {
		t.Fatalf("reading the device back: %v", err)
	}
	if !updatedAt.Equal(pinned) {
		t.Errorf("updated_at = %v, want the pinned %v", updatedAt, pinned)
	}
}

// A token that was never registered is not an error: the device is out of
// service, which is what the caller asked for.
func TestRemoveDeviceOnAnUnknownToken(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	devices := store.New(db)

	if err := devices.RemoveDevice(ctx, "tok_never"); err != nil {
		t.Fatalf("RemoveDevice: %v", err)
	}
	if got := countDevices(t, db); got != 0 {
		t.Errorf("devices = %d, want 0", got)
	}
}

// Removing a device cancels its pending deliveries, and no push goes to that
// token after the removal.
func TestARemovalCancelsThePendingDeliveries(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))

	if err := repository.RemoveDevice(ctx, "tok_a"); err != nil {
		t.Fatalf("RemoveDevice: %v", err)
	}

	if state := readDelivery(t, db, "evt_1", "tok_a").state; state != "cancelled" {
		t.Errorf("state = %q, want %q", state, "cancelled")
	}

	// The cancelled row is not claimable, so the token gets no push.
	claimed, err := repository.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	for _, row := range claimed {
		if row.Token == "tok_a" {
			t.Errorf("the claim took %q after the removal", row.Token)
		}
	}
}

// Removing a device with an attempt in flight leaves it: the attempt is
// already at the gateway, so it lands and is recorded as delivered.
func TestARemovalLeavesAnAttemptInFlight(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))

	// A worker claims the row: the attempt is at the gateway.
	claimed, err := repository.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 1 {
		t.Fatalf("claimed = %d rows, want the one", len(claimed))
	}

	if err := repository.RemoveDevice(ctx, "tok_a"); err != nil {
		t.Fatalf("RemoveDevice: %v", err)
	}

	if state := readDelivery(t, db, "evt_1", "tok_a").state; state != "sending" {
		t.Errorf("state = %q, want %q", state, "sending")
	}

	// The worker's outcome still lands.
	wrote, err := repository.Record(ctx, "evt_1", "tok_a",
		store.DeliveryDelivered, time.Now(), store.Status(202))
	if err != nil {
		t.Fatalf("Record: %v", err)
	}
	if !wrote {
		t.Error("the outcome was not written")
	}
	if state := readDelivery(t, db, "evt_1", "tok_a").state; state != "delivered" {
		t.Errorf("state = %q, want %q", state, "delivered")
	}
}

// The deliveries already delivered to that token stay recorded, with their
// event id: the removal withdraws a device, it does not erase the history.
func TestARemovalKeepsTheDeliveredRows(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))
	setState(t, db, "evt_1", "tok_a", "delivered")

	if err := repository.RemoveDevice(ctx, "tok_a"); err != nil {
		t.Fatalf("RemoveDevice: %v", err)
	}

	if state := readDelivery(t, db, "evt_1", "tok_a").state; state != "delivered" {
		t.Errorf("state = %q, want %q", state, "delivered")
	}
}

// The removal is whole: a failure in the cancellation leaves the device in
// service and its deliveries pending.
func TestARemovalThatFailsIsWhole(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))

	// The constraint makes the cancellation fail, so the removal stops in the
	// middle and the transaction has to roll the device back.
	if _, err := db.ExecContext(ctx,
		`ALTER TABLE deliveries ADD CONSTRAINT no_cancelled CHECK (state <> 'cancelled')`); err != nil {
		t.Fatalf("adding the constraint: %v", err)
	}

	if err := repository.RemoveDevice(ctx, "tok_a"); err == nil {
		t.Fatal("RemoveDevice returned no error, want the constraint's")
	}

	var state string
	if err := db.QueryRowContext(ctx, `SELECT state FROM devices WHERE token = $1`, "tok_a").Scan(&state); err != nil {
		t.Fatalf("reading the device back: %v", err)
	}
	if state != string(store.DeviceActive) {
		t.Errorf("device state = %q, want %q", state, store.DeviceActive)
	}
	if state := readDelivery(t, db, "evt_1", "tok_a").state; state != "pending" {
		t.Errorf("state = %q, want %q", state, "pending")
	}
}

// mustRegister puts a device in service for a user.
func mustRegister(t *testing.T, devices *store.Store, userID, token string) {
	t.Helper()
	if _, err := devices.RegisterDevice(t.Context(), userID, token, "ios"); err != nil {
		t.Fatalf("RegisterDevice: %v", err)
	}
}

// activeDevices returns the tokens the fan-out set holds for a user. The
// query is written out here rather than called, so the store carries no
// method with no caller.
func activeDevices(t *testing.T, db *sql.DB, userID string) []string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(),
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

// countDevices counts every row in the devices table.
func countDevices(t *testing.T, db *sql.DB) int {
	t.Helper()
	var n int
	if err := db.QueryRowContext(t.Context(), `SELECT count(*) FROM devices`).Scan(&n); err != nil {
		t.Fatalf("counting devices: %v", err)
	}
	return n
}

// pinUpdatedAt sets the device's timestamp, so a later write is visible.
func pinUpdatedAt(t *testing.T, db *sql.DB, token string, when time.Time) {
	t.Helper()
	if _, err := db.ExecContext(t.Context(),
		`UPDATE devices SET updated_at = $1 WHERE token = $2`, when, token); err != nil {
		t.Fatalf("pinning the removal time: %v", err)
	}
}
