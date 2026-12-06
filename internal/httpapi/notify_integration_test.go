//go:build integration

package httpapi_test

import (
	"database/sql"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/Farber98/challenge-notifications/internal/deviceregistry"
	"github.com/Farber98/challenge-notifications/internal/httpapi"
	"github.com/Farber98/challenge-notifications/internal/ingestion"
	"github.com/Farber98/challenge-notifications/internal/store"
	"github.com/Farber98/challenge-notifications/internal/testdb"
)

// firstTitle is the title the first post of an event carries.
const firstTitle = "Fall detected, Room 14"

// The same event twice is one event and one target set, and both posts are
// answered 202: a repeat is the event we already have.
func TestTheSameEventTwiceIsOneEventAndOneTargetSet(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	mustRegister(t, repository, "user_1", "tok_a")

	for range 2 {
		if code := postEvent(server, eventBody("evt_1", "user_1", firstTitle)); code != http.StatusAccepted {
			t.Fatalf("status = %d, want %d", code, http.StatusAccepted)
		}
	}

	if rows := countRows(t, db, "SELECT count(*) FROM events WHERE event_id = $1", "evt_1"); rows != 1 {
		t.Errorf("events = %d, want 1", rows)
	}
	if rows := countRows(t, db, "SELECT count(*) FROM deliveries WHERE event_id = $1", "evt_1"); rows != 1 {
		t.Errorf("deliveries = %d, want 1", rows)
	}
	if place := placeOf(t, db, "user_1"); place != 1 {
		t.Errorf("place = %d, want 1", place)
	}
}

// Two concurrent posts of one event leave one event and one target set: the
// database decides who stores it.
func TestTwoConcurrentPostsOfOneEventAreOneEventAndOneTargetSet(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	mustRegister(t, repository, "user_1", "tok_a")

	var wg sync.WaitGroup
	codes := make([]int, 2)
	start := make(chan struct{})
	for i := range codes {
		wg.Go(func() {
			<-start
			codes[i] = postEvent(server, eventBody("evt_1", "user_1", firstTitle))
		})
	}
	close(start)
	wg.Wait()

	for i, code := range codes {
		if code != http.StatusAccepted {
			t.Errorf("post %d: status = %d, want %d", i, code, http.StatusAccepted)
		}
	}
	if rows := countRows(t, db, "SELECT count(*) FROM events WHERE event_id = $1", "evt_1"); rows != 1 {
		t.Errorf("events = %d, want 1", rows)
	}
	if rows := countRows(t, db, "SELECT count(*) FROM deliveries WHERE event_id = $1", "evt_1"); rows != 1 {
		t.Errorf("deliveries = %d, want 1", rows)
	}
}

// A repeat naming another recipient and another title is still the same
// event: the stored one and its target set are unchanged.
func TestARepeatWithAnotherRecipientChangesNothing(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	mustRegister(t, repository, "user_1", "tok_a")
	mustRegister(t, repository, "user_2", "tok_b")

	if code := postEvent(server, eventBody("evt_1", "user_1", firstTitle)); code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", code, http.StatusAccepted)
	}
	if code := postEvent(server, eventBody("evt_1", "user_2", "Fall detected, Room 14, again")); code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", code, http.StatusAccepted)
	}

	var recipient string
	if err := db.QueryRowContext(t.Context(),
		"SELECT recipient_user_id FROM events WHERE event_id = $1", "evt_1").Scan(&recipient); err != nil {
		t.Fatalf("reading the stored event: %v", err)
	}
	if recipient != "user_1" {
		t.Errorf("recipient_user_id = %q, want user_1", recipient)
	}
	if rows := countRows(t, db, "SELECT count(*) FROM deliveries WHERE event_id = $1", "evt_1"); rows != 1 {
		t.Errorf("deliveries = %d, want 1", rows)
	}
	var token string
	if err := db.QueryRowContext(t.Context(),
		"SELECT token FROM deliveries WHERE event_id = $1", "evt_1").Scan(&token); err != nil {
		t.Fatalf("reading the target set: %v", err)
	}
	if token != "tok_a" {
		t.Errorf("token = %q, want tok_a", token)
	}
	var title string
	if err := db.QueryRowContext(t.Context(),
		"SELECT title FROM events WHERE event_id = $1", "evt_1").Scan(&title); err != nil {
		t.Fatalf("reading the stored title: %v", err)
	}
	if title != firstTitle {
		t.Errorf("title = %q, want %q", title, firstTitle)
	}
}

// newServerOver wires the surface to a real store.
func newServerOver(repository *store.Store) *httpapi.Server {
	logger := quietLogger()
	return httpapi.New(deviceregistry.New(repository, logger), ingestion.New(repository, logger), logger)
}

// mustRegister puts a device in service for a user.
func mustRegister(t *testing.T, repository *store.Store, userID, token string) {
	t.Helper()
	if _, err := repository.RegisterDevice(t.Context(), userID, token, "ios"); err != nil {
		t.Fatalf("RegisterDevice: %v", err)
	}
}

// postEvent sends one event and returns the status the client got. It takes
// no testing.T: it runs on worker goroutines, where a Fatalf would end the
// wrong goroutine and the failure would be lost.
func postEvent(server *httpapi.Server, body string) int {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest("POST", "/notify", strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	server.Handler().ServeHTTP(recorder, request)
	return recorder.Code
}

// eventBody is an event the ingestion accepts.
func eventBody(eventID, recipient, title string) string {
	return `{"event_id":"` + eventID + `","recipient_user_id":"` + recipient + `",` +
		`"title":"` + title + `","body":"Mrs. Hansen, please check immediately",` +
		`"priority":"normal","occurred_at":"2026-05-23T18:53:49Z"}`
}

// placeOf reads the last place taken in a recipient's order.
func placeOf(t *testing.T, db *sql.DB, recipient string) int64 {
	t.Helper()
	var place int64
	if err := db.QueryRowContext(t.Context(),
		"SELECT last_position FROM recipient_positions WHERE recipient_user_id = $1", recipient).Scan(&place); err != nil {
		t.Fatalf("reading the recipient's place: %v", err)
	}
	return place
}

// countRows counts what one query returns.
func countRows(t *testing.T, db *sql.DB, query, eventID string) int {
	t.Helper()
	var rows int
	if err := db.QueryRowContext(t.Context(), query, eventID).Scan(&rows); err != nil {
		t.Fatalf("counting rows: %v", err)
	}
	return rows
}
