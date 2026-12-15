//go:build integration

package httpapi_test

import (
	"bytes"
	"database/sql"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Farber98/challenge-notifications/internal/httpapi"
	"github.com/Farber98/challenge-notifications/internal/store"
	"github.com/Farber98/challenge-notifications/internal/testdb"
)

// A callback for a delivered pair records the moment the phone rang.
func TestACallbackForADeliveredPairRecordsDeliveredAt(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	mustRegister(t, repository, "user_1", "tok_a")
	postEvent(server, eventBody("evt_1", "user_1", firstTitle))
	deliver(t, db, "evt_1", "tok_a")

	if code := postConfirmation(server, confirmationBody("evt_1", "tok_a", 1770000000.5, "delivered")).Code; code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", code, http.StatusAccepted)
	}

	at := deliveredAt(t, db, "evt_1", "tok_a")
	if at == nil {
		t.Fatal("delivered_at is null, want the moment the provider sent")
	}
	want := time.Unix(1770000000, 500000000)
	if !at.Equal(want) {
		t.Errorf("delivered_at = %v, want %v", at, want)
	}
}

// The lines of a delivered pair name its event and its token: the access
// line names the event, and the confirmation names the pair.
func TestTheLinesOfADeliveredPairNameItsEventAndItsToken(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	var lines bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&lines, nil))
	server := newServerOverWithLogger(repository, logger)

	mustRegister(t, repository, "user_1", "tok_a")
	postEvent(server, eventBody("evt_1", "user_1", firstTitle))
	deliver(t, db, "evt_1", "tok_a")
	// Only the callback's lines are read, so the access line of the notify
	// cannot pass for the one of the callback.
	lines.Reset()

	if code := postConfirmation(server, confirmationBody("evt_1", "tok_a", 1770000000.5, "delivered")).Code; code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", code, http.StatusAccepted)
	}

	access := logLine(t, lines.String(), "request")
	if !strings.Contains(access, `"event_id":"evt_1"`) {
		t.Errorf("the access line does not name the event:\n%s", access)
	}
	confirmation := logLine(t, lines.String(), "delivery confirmation")
	if !strings.Contains(confirmation, `"event_id":"evt_1"`) || !strings.Contains(confirmation, `"token":"tok_a"`) {
		t.Errorf("the confirmation does not name the pair:\n%s", confirmation)
	}
}

// A repeat callback answers 202 and keeps the first delivered_at.
func TestARepeatCallbackAnswers202AndKeepsTheFirstDeliveredAt(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	mustRegister(t, repository, "user_1", "tok_a")
	postEvent(server, eventBody("evt_1", "user_1", firstTitle))
	deliver(t, db, "evt_1", "tok_a")

	postConfirmation(server, confirmationBody("evt_1", "tok_a", 1770000000.5, "delivered"))

	if code := postConfirmation(server, confirmationBody("evt_1", "tok_a", 1770000009.25, "delivered")).Code; code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", code, http.StatusAccepted)
	}

	at := deliveredAt(t, db, "evt_1", "tok_a")
	if at == nil {
		t.Fatal("delivered_at is null, want the moment the provider sent")
	}
	want := time.Unix(1770000000, 500000000)
	if !at.Equal(want) {
		t.Errorf("delivered_at = %v, want the first one, %v", at, want)
	}
}

// A callback for an unknown pair answers 202 and writes nothing.
func TestACallbackForAnUnknownPairAnswers202AndWritesNothing(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	mustRegister(t, repository, "user_1", "tok_a")
	postEvent(server, eventBody("evt_1", "user_1", firstTitle))
	deliver(t, db, "evt_1", "tok_a")

	if code := postConfirmation(server, confirmationBody("evt_9", "tok_z", 1770000000.5, "delivered")).Code; code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", code, http.StatusAccepted)
	}

	if rows := confirmedRows(t, db); rows != 0 {
		t.Errorf("confirmed rows = %d, want none: the pair is not ours", rows)
	}
}

// A callback whose status is not delivered answers 202 and records nothing.
func TestACallbackThatIsNotDeliveredAnswers202AndRecordsNothing(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	mustRegister(t, repository, "user_1", "tok_a")
	postEvent(server, eventBody("evt_1", "user_1", firstTitle))
	deliver(t, db, "evt_1", "tok_a")

	if code := postConfirmation(server, confirmationBody("evt_1", "tok_a", 1770000000.5, "failed")).Code; code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", code, http.StatusAccepted)
	}

	if rows := confirmedRows(t, db); rows != 0 {
		t.Errorf("confirmed rows = %d, want none: the delivery did not happen", rows)
	}
}

// A callback for a pair that was never pushed answers 202 and writes
// nothing: the row is pending, and the phone never rang.
func TestACallbackForAPairThatWasNeverPushedAnswers202AndWritesNothing(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	mustRegister(t, repository, "user_1", "tok_a")
	postEvent(server, eventBody("evt_1", "user_1", firstTitle))

	if code := postConfirmation(server, confirmationBody("evt_1", "tok_a", 1770000000.5, "delivered")).Code; code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", code, http.StatusAccepted)
	}

	if rows := confirmedRows(t, db); rows != 0 {
		t.Errorf("confirmed rows = %d, want none: the pair never reached the provider", rows)
	}
}

// A body that is not a confirmation is refused with 400, and nothing is
// written: it is not one JSON object, or it names no pair.
func TestABodyThatIsNotAConfirmationAnswers400AndWritesNothing(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	mustRegister(t, repository, "user_1", "tok_a")
	postEvent(server, eventBody("evt_1", "user_1", firstTitle))
	deliver(t, db, "evt_1", "tok_a")

	for _, body := range []string{
		`null`,
		`[]`,
		`not json`,
		`{"device_token":"tok_a","delivered_at":1770000000.5,"status":"delivered"}`,
		`{"event_id":"evt_1","delivered_at":1770000000.5,"status":"delivered"}`,
	} {
		if code := postConfirmation(server, body).Code; code != http.StatusBadRequest {
			t.Errorf("body %q: status = %d, want %d", body, code, http.StatusBadRequest)
		}
	}

	if rows := confirmedRows(t, db); rows != 0 {
		t.Errorf("confirmed rows = %d, want none: the body was not a confirmation", rows)
	}
}

// deliver marks a delivery delivered, so the confirmation lands on a pair the
// provider accepted.
func deliver(t *testing.T, db *sql.DB, eventID, token string) {
	t.Helper()
	if _, err := db.ExecContext(t.Context(),
		`UPDATE deliveries SET state = 'delivered' WHERE event_id = $1 AND token = $2`,
		eventID, token); err != nil {
		t.Fatalf("marking the delivery delivered: %v", err)
	}
}

// deliveredAt reads the moment the confirmation recorded, or nil when there
// is none.
func deliveredAt(t *testing.T, db *sql.DB, eventID, token string) *time.Time {
	t.Helper()
	var at sql.NullTime
	if err := db.QueryRowContext(t.Context(),
		`SELECT delivered_at FROM deliveries WHERE event_id = $1 AND token = $2`,
		eventID, token).Scan(&at); err != nil {
		t.Fatalf("reading the confirmation: %v", err)
	}
	if !at.Valid {
		return nil
	}
	return &at.Time
}

// confirmedRows counts the rows a confirmation wrote.
func confirmedRows(t *testing.T, db *sql.DB) int {
	t.Helper()
	var rows int
	if err := db.QueryRowContext(t.Context(),
		"SELECT count(*) FROM deliveries WHERE delivered_at IS NOT NULL").Scan(&rows); err != nil {
		t.Fatalf("counting the confirmed rows: %v", err)
	}
	return rows
}

// postConfirmation sends one confirmation and returns what the client got.
func postConfirmation(server *httpapi.Server, body string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest("POST", "/devices/confirm", strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	server.Handler().ServeHTTP(recorder, request)
	return recorder
}

// confirmationBody is a confirmation the provider sends.
func confirmationBody(eventID, token string, at float64, status string) string {
	return `{"event_id":"` + eventID + `","device_token":"` + token + `",` +
		`"delivered_at":` + strconv.FormatFloat(at, 'f', -1, 64) +
		`,"status":"` + status + `"}`
}
