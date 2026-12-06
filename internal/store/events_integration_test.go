//go:build integration

package store_test

import (
	"database/sql"
	"fmt"
	"sync"
	"testing"

	"github.com/Farber98/challenge-notifications/internal/store"
	"github.com/Farber98/challenge-notifications/internal/testdb"
)

// The target set is the recipient's devices and nobody else's: the fan-out
// joins the two by string equality.
func TestTheTargetSetIsTheRecipientsActiveDevices(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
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
	ctx := t.Context()
	db := testdb.New(t)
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
	ctx := t.Context()
	db := testdb.New(t)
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
	ctx := t.Context()
	db := testdb.New(t)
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

// A recipient with no device in service has no target: the store says so,
// and it writes no delivery row.
func TestARecipientWithNoDeviceHasNoTarget(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	devices := store.New(db)

	result, err := devices.AcceptEvent(ctx, event("evt_1", "user_1"))
	if err != nil {
		t.Fatalf("AcceptEvent: %v", err)
	}
	if result.Targets != 0 {
		t.Errorf("Targets = %d, want 0: the recipient has no device", result.Targets)
	}
	if rows := deliveryRows(t, db, "evt_1"); len(rows) != 0 {
		t.Errorf("deliveries = %d, want none", len(rows))
	}
}

// A repeat is not stored again, and the store says so: the flag tells the
// caller the event is the one we already have.
func TestARepeatIsNotStoredAgain(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	devices := store.New(db)

	if _, err := devices.AcceptEvent(ctx, event("evt_1", "user_1")); err != nil {
		t.Fatalf("AcceptEvent: %v", err)
	}
	result, err := devices.AcceptEvent(ctx, event("evt_1", "user_1"))
	if err != nil {
		t.Fatalf("AcceptEvent: %v", err)
	}
	if result.Stored {
		t.Error("Stored = true, want false for a repeat")
	}
}

// The stored event holds every field as it was sent, including a clock
// nobody can parse: a strange clock is still the upstream's.
func TestTheStoredEventHoldsTheFieldsAsTheyWereSent(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	devices := store.New(db)

	sent := store.Event{
		EventID:         "evt_1",
		RecipientUserID: "user_1",
		Title:           "Fall detected, Room 14",
		Body:            "Mrs. Hansen, please check immediately",
		Priority:        store.PriorityHigh,
		OccurredAt:      "not a clock",
	}
	if _, err := devices.AcceptEvent(ctx, sent); err != nil {
		t.Fatalf("AcceptEvent: %v", err)
	}

	var title, body, priority, occurredAt string
	if err := db.QueryRowContext(ctx,
		"SELECT title, body, priority, occurred_at FROM events WHERE event_id = $1", "evt_1").
		Scan(&title, &body, &priority, &occurredAt); err != nil {
		t.Fatalf("reading the stored event: %v", err)
	}
	for _, field := range []struct{ name, got, want string }{
		{"title", title, sent.Title},
		{"body", body, sent.Body},
		{"priority", priority, sent.Priority},
		{"occurred_at", occurredAt, sent.OccurredAt},
	} {
		if field.got != field.want {
			t.Errorf("%s = %q, want %q", field.name, field.got, field.want)
		}
	}
}

// The places are one and two: the order is the order we accepted the events
// in, and the first event of a recipient holds place 1.
func TestTheFirstEventHasPositionOneAndTheSecondHasPositionTwo(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	devices := store.New(db)

	mustRegister(t, devices, "user_1", "tok_a")

	for _, id := range []string{"evt_1", "evt_2"} {
		if _, err := devices.AcceptEvent(ctx, event(id, "user_1")); err != nil {
			t.Fatalf("AcceptEvent: %v", err)
		}
	}

	if got := positionOf(t, db, "evt_1"); got != 1 {
		t.Errorf("the first event's position = %d, want 1", got)
	}
	if got := positionOf(t, db, "evt_2"); got != 2 {
		t.Errorf("the second event's position = %d, want 2", got)
	}
}

// Two events for one recipient arriving at once take two different places:
// the recipient's row is the lock, and the second waits for it.
func TestTwoConcurrentEventsTakeTwoDifferentPlaces(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	devices := store.New(db)

	mustRegister(t, devices, "user_1", "tok_a")

	// The row is held while the first event is inside the transaction, so
	// the second event really does arrive while the first one is there.
	testdb.Exec(t, db, `CREATE FUNCTION hold_the_place() RETURNS trigger AS $$
		BEGIN
			PERFORM pg_sleep(0.2);
			RETURN NEW;
		END;
		$$ LANGUAGE plpgsql`)
	testdb.Exec(t, db, `CREATE TRIGGER hold BEFORE INSERT OR UPDATE ON recipient_positions
		FOR EACH ROW EXECUTE FUNCTION hold_the_place()`)

	var wg sync.WaitGroup
	errs := make([]error, 2)
	start := make(chan struct{})
	for i := range errs {
		wg.Go(func() {
			<-start
			_, errs[i] = devices.AcceptEvent(ctx, event(fmt.Sprintf("evt_%d", i+1), "user_1"))
		})
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("event %d: AcceptEvent: %v", i+1, err)
		}
	}
	first, second := positionOf(t, db, "evt_1"), positionOf(t, db, "evt_2")
	if first == second {
		t.Errorf("the places = %d and %d, want two different ones", first, second)
	}
}

// The order is per recipient: one recipient's places do not move another's.
func TestTwoRecipientsHaveIndependentPositions(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	devices := store.New(db)

	mustRegister(t, devices, "user_1", "tok_a")
	mustRegister(t, devices, "user_2", "tok_b")

	for _, e := range []struct{ id, recipient string }{
		{"evt_1", "user_1"},
		{"evt_2", "user_1"},
		{"evt_3", "user_2"},
	} {
		if _, err := devices.AcceptEvent(ctx, event(e.id, e.recipient)); err != nil {
			t.Fatalf("AcceptEvent: %v", err)
		}
	}

	first, other := positionOf(t, db, "evt_1"), positionOf(t, db, "evt_3")
	if other != first {
		t.Errorf("the other recipient's place = %d, want %d: one recipient's order does not move another's",
			other, first)
	}
}

// A rolled-back ingestion takes its place with it: the place was taken inside
// the transaction, so the next event holds place 1.
func TestARolledBackIngestionLeavesNoHoleInThePositions(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	devices := store.New(db)

	mustRegister(t, devices, "user_1", "tok_a")

	// The fan-out cannot be written, so the ingestion fails after the place
	// was taken and the transaction rolls back.
	testdb.Exec(t, db, `ALTER TABLE deliveries ADD CONSTRAINT reject CHECK (false)`)
	if _, err := devices.AcceptEvent(ctx, event("evt_1", "user_1")); err == nil {
		t.Fatal("AcceptEvent accepted an event whose deliveries cannot be written")
	}
	testdb.Exec(t, db, `ALTER TABLE deliveries DROP CONSTRAINT reject`)

	if _, err := devices.AcceptEvent(ctx, event("evt_2", "user_1")); err != nil {
		t.Fatalf("AcceptEvent: %v", err)
	}
	if got := positionOf(t, db, "evt_2"); got != 1 {
		t.Errorf("the next event's position = %d, want 1: the rolled-back place left no hole", got)
	}
}

// The place belongs to the event, so every row of one event carries it, and
// the next event's rows carry the next place.
func TestTheDeliveryRowsCarryTheEventsPosition(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	devices := store.New(db)

	mustRegister(t, devices, "user_1", "tok_a")
	mustRegister(t, devices, "user_1", "tok_b")

	for _, id := range []string{"evt_1", "evt_2"} {
		if _, err := devices.AcceptEvent(ctx, event(id, "user_1")); err != nil {
			t.Fatalf("AcceptEvent: %v", err)
		}
	}

	first, second := deliveryRows(t, db, "evt_1"), deliveryRows(t, db, "evt_2")
	if len(first) != 2 || len(second) != 2 {
		t.Fatalf("the deliveries = %d and %d, want one per device", len(first), len(second))
	}
	for _, row := range first {
		if row.position != first[0].position {
			t.Errorf("the delivery of evt_1 to %s has position %d, want %d: every row of one event carries its place",
				row.token, row.position, first[0].position)
		}
	}
	if second[0].position == first[0].position {
		t.Errorf("the second event's position = %d, want a different one from %d",
			second[0].position, first[0].position)
	}
}

// positionOf reads the place an event holds in its recipient's order.
func positionOf(t *testing.T, db *sql.DB, eventID string) int64 {
	t.Helper()
	rows := deliveryRows(t, db, eventID)
	if len(rows) != 1 {
		t.Fatalf("the deliveries of %s = %d, want 1", eventID, len(rows))
	}
	return rows[0].position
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
	position  int64
}

// deliveryRows returns the delivery rows of an event, in token order. The
// query is written here rather than called, so the store carries no reader
// with no caller.
func deliveryRows(t *testing.T, db *sql.DB, eventID string) []deliveryRow {
	t.Helper()
	rows, err := db.QueryContext(t.Context(),
		`SELECT event_id, token, recipient_user_id, position FROM deliveries WHERE event_id = $1 ORDER BY token`,
		eventID)
	if err != nil {
		t.Fatalf("reading the deliveries: %v", err)
	}
	defer rows.Close()

	var found []deliveryRow
	for rows.Next() {
		var row deliveryRow
		if err := rows.Scan(&row.eventID, &row.token, &row.recipient, &row.position); err != nil {
			t.Fatalf("scanning the deliveries: %v", err)
		}
		found = append(found, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading the deliveries: %v", err)
	}
	return found
}
