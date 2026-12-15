//go:build integration

package delivery_test

import (
	"database/sql"
	"net/http"
	"testing"
	"time"

	"github.com/Farber98/challenge-notifications/internal/delivery"
	"github.com/Farber98/challenge-notifications/internal/gateway"
	"github.com/Farber98/challenge-notifications/internal/store"
	"github.com/Farber98/challenge-notifications/internal/testdb"
)

// A row the provider accepted while the service was down is delivered, and
// the claim does not take it again.
func TestARowTheProviderAcceptedIsDeliveredAndNotSentAgain(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)
	crashed(t, repository, "evt_1", "user_1", "tok_a")

	gw := &fakeGateway{attempts: []gateway.Attempt{
		{EventID: "evt_1", Token: "tok_a", Status: http.StatusAccepted},
	}}
	service := delivery.New(repository, gw, &fakeMetrics{}, 1, 16, quietLogger())

	open, err := service.Open(ctx)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := service.Recover(ctx, open, 0); err != nil {
		t.Fatalf("Recover: %v", err)
	}

	if got := state(t, db, "evt_1", "tok_a"); got != string(store.DeliveryDelivered) {
		t.Errorf("state = %q, want %q", got, store.DeliveryDelivered)
	}
	claimed, err := repository.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 0 {
		t.Errorf("the claim took %d rows, want none: the row is delivered", len(claimed))
	}
}

// A row the provider did not accept goes back to pending, and the claim
// takes it again.
func TestARowTheProviderDidNotAcceptReturnsToPending(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)
	crashed(t, repository, "evt_1", "user_1", "tok_a")

	gw := &fakeGateway{}
	service := delivery.New(repository, gw, &fakeMetrics{}, 1, 16, quietLogger())

	open, err := service.Open(ctx)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := service.Recover(ctx, open, 0); err != nil {
		t.Fatalf("Recover: %v", err)
	}

	if got := state(t, db, "evt_1", "tok_a"); got != string(store.DeliveryPending) {
		t.Errorf("state = %q, want %q", got, store.DeliveryPending)
	}
	claimed, err := repository.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 1 {
		t.Fatalf("the claim took %d rows, want the one that went back to pending", len(claimed))
	}
}

// A row whose budget is spent fails: a crash cannot buy an extra attempt.
func TestARowWhoseBudgetIsSpentFailsAfterTheCrash(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)
	crashed(t, repository, "evt_1", "user_1", "tok_a")

	// The claim charges the attempt, so the budget is spent by claiming
	// and failing the row until the tenth attempt.
	for range 9 {
		if _, err := repository.Claim(ctx, 1); err != nil {
			t.Fatalf("Claim: %v", err)
		}
		if _, err := repository.Record(ctx, "evt_1", "tok_a", store.DeliveryPending, time.Now(), store.Status(500)); err != nil {
			t.Fatalf("Record: %v", err)
		}
	}
	if _, err := repository.Claim(ctx, 1); err != nil {
		t.Fatalf("Claim: %v", err)
	}

	gw := &fakeGateway{}
	service := delivery.New(repository, gw, &fakeMetrics{}, 1, 16, quietLogger())

	open, err := service.Open(ctx)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := service.Recover(ctx, open, 0); err != nil {
		t.Fatalf("Recover: %v", err)
	}

	if got := state(t, db, "evt_1", "tok_a"); got != string(store.DeliveryFailed) {
		t.Errorf("state = %q, want %q", got, store.DeliveryFailed)
	}
}

// A row that was never claimed needs no recovery: the claim finds it.
func TestAPendingRowNeedsNoRecovery(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)
	register(t, repository, "user_1", "tok_a")
	accept(t, repository, "evt_1", "user_1")

	gw := &fakeGateway{}
	service := delivery.New(repository, gw, &fakeMetrics{}, 1, 16, quietLogger())

	open, err := service.Open(ctx)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if len(open) != 0 {
		t.Fatalf("open = %d rows, want none: nothing was claimed", len(open))
	}
	if err := service.Recover(ctx, open, 0); err != nil {
		t.Fatalf("Recover: %v", err)
	}

	claimed, err := repository.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 1 {
		t.Fatalf("the claim took %d rows, want the one that was waiting", len(claimed))
	}
}

// A resolved row stops blocking its recipient's next event.
func TestAResolvedRowStopsBlockingTheNextEvent(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)
	register(t, repository, "user_1", "tok_a")
	accept(t, repository, "evt_1", "user_1")
	accept(t, repository, "evt_2", "user_1")

	// The claim takes the first event, and the gate holds the second.
	if _, err := repository.Claim(ctx, 10); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	claimed, err := repository.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 0 {
		t.Fatalf("the claim took %d rows, want none: the gate holds the second event", len(claimed))
	}

	gw := &fakeGateway{attempts: []gateway.Attempt{
		{EventID: "evt_1", Token: "tok_a", Status: http.StatusAccepted},
	}}
	service := delivery.New(repository, gw, &fakeMetrics{}, 1, 16, quietLogger())

	open, err := service.Open(ctx)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := service.Recover(ctx, open, 0); err != nil {
		t.Fatalf("Recover: %v", err)
	}

	claimed, err = repository.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 1 || claimed[0].EventID != "evt_2" {
		t.Errorf("the claim took %+v, want the second event", claimed)
	}
}

// crashed leaves a delivery row the way a kill leaves it: claimed, and never
// finished.
func crashed(t *testing.T, repository *store.Store, eventID, userID, token string) {
	t.Helper()
	register(t, repository, userID, token)
	accept(t, repository, eventID, userID)
	if _, err := repository.Claim(t.Context(), 10); err != nil {
		t.Fatalf("Claim: %v", err)
	}
}

// register puts a device in service for a user.
func register(t *testing.T, repository *store.Store, userID, token string) {
	t.Helper()
	if _, err := repository.RegisterDevice(t.Context(), userID, token, "ios"); err != nil {
		t.Fatalf("RegisterDevice: %v", err)
	}
}

// accept stores an event, so the deliveries exist.
func accept(t *testing.T, repository *store.Store, eventID, userID string) {
	t.Helper()
	if _, err := repository.AcceptEvent(t.Context(), store.Event{
		EventID:         eventID,
		RecipientUserID: userID,
		Title:           "Fall detected, Room 14",
		Body:            "Mrs. Hansen, please check immediately",
		Priority:        store.PriorityNormal,
		OccurredAt:      "2026-05-23T18:53:49Z",
	}); err != nil {
		t.Fatalf("AcceptEvent: %v", err)
	}
}

// state reads the state of a delivery row.
func state(t *testing.T, db *sql.DB, eventID, token string) string {
	t.Helper()
	var got string
	if err := db.QueryRowContext(t.Context(),
		`SELECT state FROM deliveries WHERE event_id = $1 AND token = $2`,
		eventID, token).Scan(&got); err != nil {
		t.Fatalf("reading the delivery: %v", err)
	}
	return got
}
