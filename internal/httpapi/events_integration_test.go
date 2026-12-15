//go:build integration

package httpapi_test

import (
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Farber98/challenge-notifications/internal/delivery"
	"github.com/Farber98/challenge-notifications/internal/gateway"
	"github.com/Farber98/challenge-notifications/internal/httpapi"
	"github.com/Farber98/challenge-notifications/internal/store"
	"github.com/Farber98/challenge-notifications/internal/testdb"
)

// The trace answers the event it was asked about, and one entry per device
// the event was aimed at.
func TestTheTraceAnswersTheEventAndItsDeliveries(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	mustRegister(t, repository, "user_1", "tok_a")
	mustRegister(t, repository, "user_1", "tok_b")
	postEvent(server, eventBody("evt_1", "user_1", firstTitle))

	recorder := getTrace(server, "evt_1")
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", recorder.Code, http.StatusOK, recorder.Body)
	}
	answer := decodeTrace(t, recorder)
	if answer.EventID != "evt_1" {
		t.Errorf("event_id = %q, want evt_1", answer.EventID)
	}
	if answer.RecipientUserID != "user_1" {
		t.Errorf("recipient_user_id = %q, want user_1", answer.RecipientUserID)
	}
	if answer.Title != firstTitle {
		t.Errorf("title = %q, want %q", answer.Title, firstTitle)
	}
	if answer.Body != "Mrs. Hansen, please check immediately" {
		t.Errorf("body = %q, want the body as it was sent", answer.Body)
	}
	if answer.Priority != store.PriorityNormal {
		t.Errorf("priority = %q, want %q", answer.Priority, store.PriorityNormal)
	}
	if answer.OccurredAt != "2026-05-23T18:53:49Z" {
		t.Errorf("occurred_at = %q, want the clock as it was sent", answer.OccurredAt)
	}
	if len(answer.Deliveries) != 2 {
		t.Fatalf("deliveries = %d, want one per device", len(answer.Deliveries))
	}
	tokens := make([]string, 0, len(answer.Deliveries))
	for _, entry := range answer.Deliveries {
		tokens = append(tokens, entry.DeviceToken)
	}
	slices.Sort(tokens)
	if !slices.Equal(tokens, []string{"tok_a", "tok_b"}) {
		t.Errorf("the deliveries are for %v, want one entry per device", tokens)
	}
}

// Each entry carries what happened to one push: the token, the state, the
// attempt count, the last status and the timestamps.
func TestTheTraceEntryCarriesTheTokenTheStateTheAttemptsTheStatusAndTheTimestamps(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	mustRegister(t, repository, "user_1", "tok_a")
	postEvent(server, eventBody("evt_1", "user_1", firstTitle))

	answer := decodeTrace(t, getTrace(server, "evt_1"))
	if len(answer.Deliveries) != 1 {
		t.Fatalf("deliveries = %d, want the one device of user_1", len(answer.Deliveries))
	}
	entry := answer.Deliveries[0]
	if entry.DeviceToken != "tok_a" {
		t.Errorf("device_token = %q, want tok_a", entry.DeviceToken)
	}
	if entry.State != string(store.DeliveryPending) {
		t.Errorf("state = %q, want %q", entry.State, store.DeliveryPending)
	}
	if entry.Attempts != 0 {
		t.Errorf("attempts = %d, want 0: the push was never tried", entry.Attempts)
	}
	if entry.LastStatus != nil {
		t.Errorf("last_status = %d, want null: the pair was never pushed", *entry.LastStatus)
	}
	if entry.DeliveredAt != nil {
		t.Errorf("delivered_at = %v, want null: the phone never rang", entry.DeliveredAt)
	}
	if entry.UpdatedAt.IsZero() {
		t.Error("updated_at is zero, want the moment the row was written")
	}
	if answer.AcceptedAt.IsZero() {
		t.Error("accepted_at is zero, want the moment the event was accepted")
	}
}

// The answer carries the moment the phone rang: the callback recorded it, and
// the trace reads it back.
func TestTheTraceCarriesTheMomentThePhoneRang(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	mustRegister(t, repository, "user_1", "tok_a")
	postEvent(server, eventBody("evt_1", "user_1", firstTitle))

	// The pair was pushed, and the callback landed on it.
	deliver(t, db, "evt_1", "tok_a")
	postConfirmation(server, confirmationBody("evt_1", "tok_a", 1770000000.5, "delivered"))

	answer := decodeTrace(t, getTrace(server, "evt_1"))
	if len(answer.Deliveries) != 1 {
		t.Fatalf("deliveries = %d, want the one device of user_1", len(answer.Deliveries))
	}
	got := answer.Deliveries[0].DeliveredAt
	if got == nil {
		t.Fatal("delivered_at is null, want the moment the phone rang")
	}
	want := time.Unix(1770000000, 500000000)
	if !got.Equal(want) {
		t.Errorf("delivered_at = %v, want %v", got, want)
	}
}

// A pair that was never pushed answers a null status, and a pair whose push
// got no answer answers 0: they are different histories.
func TestTheTraceTellsAPairNeverPushedFromAPairThatGotNoAnswer(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	mustRegister(t, repository, "user_1", "tok_a")
	mustRegister(t, repository, "user_1", "tok_b")
	postEvent(server, eventBody("evt_1", "user_1", firstTitle))

	// The claim takes the rows in token order, so one device is claimed and
	// the other is not.
	if _, err := repository.Claim(t.Context(), 1); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	// A push that got no answer is recorded with the status 0.
	if _, err := repository.Record(t.Context(), "evt_1", "tok_a",
		store.DeliveryPending, time.Now(), store.Status(0)); err != nil {
		t.Fatalf("Record: %v", err)
	}

	answer := decodeTrace(t, getTrace(server, "evt_1"))
	statuses := map[string]string{}
	for _, entry := range answer.Deliveries {
		status := "null"
		if entry.LastStatus != nil {
			status = strconv.Itoa(*entry.LastStatus)
		}
		statuses[entry.DeviceToken] = status
	}
	// tok_a's push got no answer, so its status is 0; tok_b was never
	// pushed, so it has no status.
	want := map[string]string{"tok_a": "0", "tok_b": "null"}
	if !maps.Equal(statuses, want) {
		t.Errorf("the statuses are %v, want %v", statuses, want)
	}
}

// The trace of a delivered pair agrees with what the gateway saw: the
// provider's ledger says the push was accepted, and the answer says so too.
func TestTheTraceAgreesWithWhatTheGatewaySaw(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	mustRegister(t, repository, "user_1", "tok_a")
	postEvent(server, eventBody("evt_1", "user_1", firstTitle))

	// The provider's ledger holds the push it took.
	ledger := &fakeGateway{attempts: []gateway.Attempt{
		{EventID: "evt_1", Token: "tok_a", Status: http.StatusAccepted},
	}}
	// The row is claimed and never finished, the way a crash leaves it.
	if _, err := repository.Claim(t.Context(), 10); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	service := delivery.New(repository, ledger, &fakeMetrics{}, 1, 16, quietLogger())
	open, err := service.Open(t.Context())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := service.Recover(t.Context(), open, 0); err != nil {
		t.Fatalf("Recover: %v", err)
	}

	answer := decodeTrace(t, getTrace(server, "evt_1"))
	if len(answer.Deliveries) != 1 {
		t.Fatalf("deliveries = %d, want the one device of user_1", len(answer.Deliveries))
	}
	entry := answer.Deliveries[0]
	want := ledger.attempts[0].Status
	if entry.State != string(store.DeliveryDelivered) {
		t.Errorf("state = %q, want %q: the provider took the push", entry.State, store.DeliveryDelivered)
	}
	if entry.LastStatus == nil {
		t.Errorf("last_status is null, want the %d the provider gave", want)
	} else if *entry.LastStatus != want {
		t.Errorf("last_status = %d, want the %d the provider gave", *entry.LastStatus, want)
	}
}

// An event with no target answers 200 with an empty list: the event exists,
// and its empty target set is the answer.
func TestTheTraceOfAnEventWithNoTargetAnswers200WithNoDeliveries(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	postEvent(server, eventBody("evt_1", "user_1", firstTitle))

	recorder := getTrace(server, "evt_1")
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", recorder.Code, http.StatusOK, recorder.Body)
	}
	answer := decodeTrace(t, recorder)
	if answer.Deliveries == nil {
		t.Fatal("deliveries is null, want an empty list")
	}
	if len(answer.Deliveries) != 0 {
		t.Errorf("deliveries = %d, want none", len(answer.Deliveries))
	}
}

// An event the service does not have answers 404, in the one error shape.
func TestTheTraceOfAnUnknownEventAnswers404(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	recorder := getTrace(server, "evt_missing")
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d: %s", recorder.Code, http.StatusNotFound, recorder.Body)
	}
	if !strings.Contains(recorder.Body.String(), "event_not_found") {
		t.Errorf("body = %s, want the not-found code", recorder.Body)
	}
}

// getTrace asks the surface what happened to one event, and returns what the
// client got.
func getTrace(server *httpapi.Server, eventID string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest("GET", "/events/"+eventID, nil)
	server.Handler().ServeHTTP(recorder, request)
	return recorder
}

// traceAnswer is the answer the trace endpoint gives, as the test reads it.
type traceAnswer struct {
	EventID         string    `json:"event_id"`
	RecipientUserID string    `json:"recipient_user_id"`
	Title           string    `json:"title"`
	Body            string    `json:"body"`
	Priority        string    `json:"priority"`
	OccurredAt      string    `json:"occurred_at"`
	AcceptedAt      time.Time `json:"accepted_at"`
	Deliveries      []struct {
		DeviceToken string     `json:"device_token"`
		State       string     `json:"state"`
		Attempts    int        `json:"attempts"`
		LastStatus  *int       `json:"last_status"`
		DeliveredAt *time.Time `json:"delivered_at"`
		UpdatedAt   time.Time  `json:"updated_at"`
	} `json:"deliveries"`
}

// decodeTrace reads the answer the trace endpoint gave.
func decodeTrace(t *testing.T, recorder *httptest.ResponseRecorder) traceAnswer {
	t.Helper()
	var answer traceAnswer
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decoding the answer: %v", err)
	}
	return answer
}
