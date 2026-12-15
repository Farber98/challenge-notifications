//go:build integration

package httpapi_test

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Farber98/challenge-notifications/internal/delivery"
	"github.com/Farber98/challenge-notifications/internal/deviceregistry"
	"github.com/Farber98/challenge-notifications/internal/gateway"
	"github.com/Farber98/challenge-notifications/internal/httpapi"
	"github.com/Farber98/challenge-notifications/internal/ingestion"
	"github.com/Farber98/challenge-notifications/internal/observability"
	"github.com/Farber98/challenge-notifications/internal/store"
	"github.com/Farber98/challenge-notifications/internal/testdb"
)

// firstTitle is the title the first post of an event carries.
const firstTitle = "Fall detected, Room 14"

// commitHold is how long a trigger keeps the transaction open. The commit
// cannot happen before the hold is over, so an answer that arrives sooner
// did not wait for the commit.
const commitHold = 400 * time.Millisecond

// The same event twice is one event and one target set, and both posts are
// answered 202: a repeat is the event we already have.
func TestTheSameEventTwiceIsOneEventAndOneTargetSet(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	mustRegister(t, repository, "user_1", "tok_a")

	for range 2 {
		if code := postEvent(server, eventBody("evt_1", "user_1", firstTitle)).Code; code != http.StatusAccepted {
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
			codes[i] = postEvent(server, eventBody("evt_1", "user_1", firstTitle)).Code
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

	if code := postEvent(server, eventBody("evt_1", "user_1", firstTitle)).Code; code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", code, http.StatusAccepted)
	}
	if code := postEvent(server, eventBody("evt_1", "user_2", "Fall detected, Room 14, again")).Code; code != http.StatusAccepted {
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

// An event for a recipient with no device is accepted and stored: it creates
// no delivery row, and no device is invented for it.
func TestAnEventWithNoTargetIsAcceptedAndStored(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	if code := postEvent(server, eventBody("evt_1", "user_1", firstTitle)).Code; code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", code, http.StatusAccepted)
	}
	if rows := countRows(t, db, "SELECT count(*) FROM events WHERE event_id = $1", "evt_1"); rows != 1 {
		t.Errorf("events = %d, want 1", rows)
	}
	if rows := countRows(t, db, "SELECT count(*) FROM deliveries WHERE event_id = $1", "evt_1"); rows != 0 {
		t.Errorf("deliveries = %d, want 0", rows)
	}
	if rows := countRows(t, db, "SELECT count(*) FROM devices WHERE user_id = $1", "user_1"); rows != 0 {
		t.Errorf("devices = %d, want 0", rows)
	}
}

// An event with no target still takes a place: the next event for that
// recipient holds the next place.
func TestAnEventWithNoTargetStillTakesAPlace(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	for i, id := range []string{"evt_1", "evt_2"} {
		if code := postEvent(server, eventBody(id, "user_1", firstTitle)).Code; code != http.StatusAccepted {
			t.Fatalf("status = %d, want %d", code, http.StatusAccepted)
		}
		if place := placeOf(t, db, "user_1"); place != int64(i+1) {
			t.Errorf("after %s the place = %d, want %d", id, place, i+1)
		}
	}
}

// The answer waits for the commit: the event, its place and its delivery rows
// are in the database when the 202 is written, because the answer came after
// the commit.
func TestTheAnswerWaitsForTheCommit(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	mustRegister(t, repository, "user_1", "tok_a")

	// The trigger holds the commit, so the answer cannot be written before it.
	testdb.Exec(t, db, fmt.Sprintf(`CREATE FUNCTION hold_the_commit() RETURNS trigger AS $$
		BEGIN
			PERFORM pg_sleep(%f);
			RETURN NEW;
		END;
		$$ LANGUAGE plpgsql`, commitHold.Seconds()))
	testdb.Exec(t, db, `CREATE TRIGGER hold BEFORE INSERT ON events
		FOR EACH ROW EXECUTE FUNCTION hold_the_commit()`)

	start := time.Now()
	answer := postEvent(server, eventBody("evt_1", "user_1", firstTitle))

	if answer.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", answer.Code, http.StatusAccepted)
	}
	// The answer is written after the commit, not after the handler is done.
	if waited := answer.wroteAt.Sub(start); waited < commitHold {
		t.Errorf("the answer was written %v after the request, want at least %v: it has to wait for the commit",
			waited, commitHold)
	}
	if rows := countRows(t, db, "SELECT count(*) FROM events WHERE event_id = $1", "evt_1"); rows != 1 {
		t.Errorf("events = %d, want 1", rows)
	}
	if rows := countRows(t, db, "SELECT count(*) FROM deliveries WHERE event_id = $1", "evt_1"); rows != 1 {
		t.Errorf("deliveries = %d, want 1", rows)
	}
	if rows := countRows(t, db, "SELECT count(*) FROM recipient_positions WHERE recipient_user_id = $1", "user_1"); rows != 1 {
		t.Errorf("places = %d, want 1", rows)
	}
}

// A failed commit answers 500, and nothing is stored: the transaction rolled
// back, so the event, its place and its delivery rows are gone.
func TestAFailedCommitAnswers500AndLeavesNoRows(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	mustRegister(t, repository, "user_1", "tok_a")

	// The foreign key is deferred, so the insert passes and the commit is
	// what fails: the delivery points at a table with no rows.
	testdb.Exec(t, db, `CREATE TABLE gate (id text PRIMARY KEY)`)
	testdb.Exec(t, db, `ALTER TABLE deliveries ADD CONSTRAINT reject
		FOREIGN KEY (event_id) REFERENCES gate (id) DEFERRABLE INITIALLY DEFERRED`)

	if code := postEvent(server, eventBody("evt_1", "user_1", firstTitle)).Code; code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", code, http.StatusInternalServerError)
	}
	if rows := countRows(t, db, "SELECT count(*) FROM events WHERE event_id = $1", "evt_1"); rows != 0 {
		t.Errorf("events = %d, want 0", rows)
	}
	if rows := countRows(t, db, "SELECT count(*) FROM deliveries WHERE event_id = $1", "evt_1"); rows != 0 {
		t.Errorf("deliveries = %d, want 0", rows)
	}
	if rows := countRows(t, db, "SELECT count(*) FROM recipient_positions WHERE recipient_user_id = $1", "user_1"); rows != 0 {
		t.Errorf("places = %d, want 0", rows)
	}
}

// fakeGateway stands in for the provider. These tests never start the
// workers, so it is never asked to push, and its ledger holds what the test
// gave it. A release channel holds the push open, so a test can see the row
// while it is in flight.
type fakeGateway struct {
	attempts []gateway.Attempt
	release  chan struct{}
}

func (f *fakeGateway) Push(ctx context.Context, p gateway.Push) (gateway.Result, error) {
	if f.release != nil {
		<-f.release
	}
	return gateway.Result{Status: http.StatusAccepted}, nil
}

func (f *fakeGateway) Attempts(ctx context.Context) ([]gateway.Attempt, error) {
	return f.attempts, nil
}

// newServerOver wires the surface to a real store.
func newServerOver(repository *store.Store) *httpapi.Server {
	return newServerOverWithLogger(repository, quietLogger())
}

// newServerOverWithLogger builds the surface over a real repository, with a
// logger of the caller's, so a test can read the lines.
func newServerOverWithLogger(repository *store.Store, logger *slog.Logger) *httpapi.Server {
	metrics := observability.New(nil, nil, logger)
	return httpapi.New(deviceregistry.New(repository, logger), ingestion.New(repository, metrics, logger),
		delivery.New(repository, &fakeGateway{}, metrics, 1, 16, logger), repository, metrics, logger)
}

// mustRegister puts a device in service for a user.
func mustRegister(t *testing.T, repository *store.Store, userID, token string) {
	t.Helper()
	if _, err := repository.RegisterDevice(t.Context(), userID, token, "ios"); err != nil {
		t.Fatalf("RegisterDevice: %v", err)
	}
}

// response is what the client got: the status, and the moment it was written.
type response struct {
	*httptest.ResponseRecorder
	wroteAt time.Time
}

// WriteHeader remembers when the status was written. The answer is the first
// status written; a later one is a duplicate.
func (r *response) WriteHeader(code int) {
	if r.wroteAt.IsZero() {
		r.wroteAt = time.Now()
	}
	r.ResponseRecorder.WriteHeader(code)
}

// postEvent sends one event and returns what the client got. It takes no
// testing.T: it runs on worker goroutines, where a Fatalf would end the
// wrong goroutine and the failure would be lost.
func postEvent(server *httpapi.Server, body string) *response {
	recorder := &response{ResponseRecorder: httptest.NewRecorder()}
	request := httptest.NewRequest("POST", "/notify", strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	server.Handler().ServeHTTP(recorder, request)
	return recorder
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

// countRows counts what one query returns. The argument is the one the query
// binds, so the name says what it is.
func countRows(t *testing.T, db *sql.DB, query, arg string) int {
	t.Helper()
	var rows int
	if err := db.QueryRowContext(t.Context(), query, arg).Scan(&rows); err != nil {
		t.Fatalf("counting rows: %v", err)
	}
	return rows
}
