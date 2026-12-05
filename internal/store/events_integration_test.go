//go:build integration

package store_test

import (
	"context"
	"database/sql"
	"testing"

	"github.com/Farber98/challenge-notifications/internal/store"
)

// The target set is the recipient's devices and nobody else's: the fan-out
// joins the two by string equality.
func TestTheTargetSetIsTheRecipientsActiveDevices(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := testDB(t)
	devices := store.New(db)

	mustRegister(t, devices, "user_1", "tok_a")
	mustRegister(t, devices, "user_2", "tok_b")

	if _, err := devices.AcceptEvent(ctx, event("evt_1", "user_1")); err != nil {
		t.Fatalf("AcceptEvent: %v", err)
	}

	rows := deliveryRows(t, db, "evt_1")
	if len(rows) != 1 {
		t.Fatalf("deliveries = %d, want the one device of user_1", len(rows))
	}
	if rows[0].token != "tok_a" {
		t.Errorf("token = %q, want tok_a", rows[0].token)
	}
}

// A device that is out of service is not in the target set.
func TestARemovedDeviceIsNotInTheTargetSet(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := testDB(t)
	devices := store.New(db)

	mustRegister(t, devices, "user_1", "tok_a")
	mustRegister(t, devices, "user_1", "tok_b")
	if err := devices.RemoveDevice(ctx, "tok_a"); err != nil {
		t.Fatalf("RemoveDevice: %v", err)
	}

	if _, err := devices.AcceptEvent(ctx, event("evt_1", "user_1")); err != nil {
		t.Fatalf("AcceptEvent: %v", err)
	}

	rows := deliveryRows(t, db, "evt_1")
	if len(rows) != 1 || rows[0].token != "tok_b" {
		t.Errorf("deliveries = %+v, want only the device in service", rows)
	}
}

// The set is decided when the event is accepted, so a device that arrives
// afterwards is not in it.
func TestADeviceRegisteredAfterTheAcceptIsNotInTheTargetSet(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := testDB(t)
	devices := store.New(db)

	mustRegister(t, devices, "user_1", "tok_a")

	if _, err := devices.AcceptEvent(ctx, event("evt_1", "user_1")); err != nil {
		t.Fatalf("AcceptEvent: %v", err)
	}

	mustRegister(t, devices, "user_1", "tok_b")

	rows := deliveryRows(t, db, "evt_1")
	if len(rows) != 1 || rows[0].token != "tok_a" {
		t.Errorf("deliveries = %+v, want the device that was in service", rows)
	}
}

// The set is written as rows: one per device, all of them for one event.
func TestTheTargetSetIsOneDeliveryRowPerDevice(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := testDB(t)
	devices := store.New(db)

	mustRegister(t, devices, "user_1", "tok_a")
	mustRegister(t, devices, "user_1", "tok_b")

	result, err := devices.AcceptEvent(ctx, event("evt_1", "user_1"))
	if err != nil {
		t.Fatalf("AcceptEvent: %v", err)
	}
	if !result.Stored {
		t.Error("Stored = false, want true for a new event")
	}
	if result.Targets != 2 {
		t.Errorf("Targets = %d, want 2", result.Targets)
	}

	rows := deliveryRows(t, db, "evt_1")
	if len(rows) != 2 {
		t.Fatalf("deliveries = %d, want one per device", len(rows))
	}
	for _, row := range rows {
		if row.eventID != "evt_1" {
			t.Errorf("event_id = %q, want evt_1", row.eventID)
		}
		if row.recipient != "user_1" {
			t.Errorf("recipient_user_id = %q, want user_1", row.recipient)
		}
	}
}

// mustRegister puts a device in service for a user.
func mustRegister(t *testing.T, devices *store.Store, userID, token string) {
	t.Helper()
	if _, err := devices.RegisterDevice(context.Background(), userID, token, "ios"); err != nil {
		t.Fatalf("RegisterDevice: %v", err)
	}
}

// event is an event the ingestion accepts. The priority is one the table's check
// constraint accepts.
func event(eventID, recipient string) store.Event {
	return store.Event{
		EventID:         eventID,
		RecipientUserID: recipient,
		Title:           "Fall detected, Room 14",
		Body:            "Mrs. Hansen, please check immediately",
		Priority:        store.PriorityNormal,
		OccurredAt:      "2026-05-23T18:53:49Z",
	}
}

// deliveryRow is one row of the deliveries table, as the test reads it.
type deliveryRow struct {
	eventID   string
	token     string
	recipient string
}

// deliveryRows returns the delivery rows of an event, in token order. The
// query is written here rather than called, so the store carries no reader
// with no caller.
func deliveryRows(t *testing.T, db *sql.DB, eventID string) []deliveryRow {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT event_id, token, recipient_user_id FROM deliveries WHERE event_id = $1 ORDER BY token`,
		eventID)
	if err != nil {
		t.Fatalf("reading the deliveries: %v", err)
	}
	defer rows.Close()

	var found []deliveryRow
	for rows.Next() {
		var row deliveryRow
		if err := rows.Scan(&row.eventID, &row.token, &row.recipient); err != nil {
			t.Fatalf("scanning the deliveries: %v", err)
		}
		found = append(found, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading the deliveries: %v", err)
	}
	return found
}
