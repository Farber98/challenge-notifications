package httpapi_test

import (
	"bytes"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// A well-formed event is accepted with 202, and the answer carries nothing
// the client does not already have.
func TestNotifyAcceptsAWellFormedBody(t *testing.T) {
	t.Parallel()
	recorder := postNotify(t, &fakeIngestion{}, wellFormed)

	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d: %s", recorder.Code, http.StatusAccepted, recorder.Body)
	}
	if recorder.Body.Len() != 0 {
		t.Errorf("body = %q, want none", recorder.Body.String())
	}
}

// The body reaches the store as it was sent: the ids are the identity, and
// the fields are not swapped.
func TestNotifyPassesTheBodyToTheStore(t *testing.T) {
	t.Parallel()
	fake := &fakeIngestion{}
	postNotify(t, fake, wellFormed)

	if fake.event.EventID != "evt_1" {
		t.Errorf("event_id = %q, want evt_1", fake.event.EventID)
	}
	if fake.event.RecipientUserID != "user_1" {
		t.Errorf("recipient_user_id = %q, want user_1", fake.event.RecipientUserID)
	}
	if fake.event.Title != "Fall detected, Room 14" {
		t.Errorf("title = %q, want it as it was sent", fake.event.Title)
	}
	if fake.event.Body != "Mrs. Hansen, please check immediately" {
		t.Errorf("body = %q, want it as it was sent", fake.event.Body)
	}
	if fake.event.Priority != "high" {
		t.Errorf("priority = %q, want it as it was sent", fake.event.Priority)
	}
	if fake.event.OccurredAt != "2026-05-23T18:53:49Z" {
		t.Errorf("occurred_at = %q, want it as it was sent", fake.event.OccurredAt)
	}
}

// An event with no event id or no recipient is refused with 400, and nothing
// is stored.
func TestNotifyRefusesAMissingIdentifier(t *testing.T) {
	t.Parallel()
	for _, body := range []string{
		`{"recipient_user_id":"user_1"}`,
		`{"event_id":"evt_1"}`,
	} {
		fake := &fakeIngestion{}
		recorder := postNotify(t, fake, body)

		if recorder.Code != http.StatusBadRequest {
			t.Errorf("body %q: status = %d, want %d", body, recorder.Code, http.StatusBadRequest)
		}
		if fake.called {
			t.Errorf("body %q: the store was called, want nothing written", body)
		}
	}
}

// A body that is not one JSON object is refused, whatever shape it takes.
func TestNotifyRefusesABodyThatIsNotOneObject(t *testing.T) {
	t.Parallel()
	for _, body := range []string{
		`null`,
		`[]`,
		`not json`,
		`{"event_id":"evt_1","recipient_user_id":"user_1"}{"event_id":"evt_2"}`,
	} {
		recorder := postNotify(t, &fakeIngestion{}, body)

		if recorder.Code != http.StatusBadRequest {
			t.Errorf("body %q: status = %d, want %d", body, recorder.Code, http.StatusBadRequest)
		}
	}
}

// A body over the cap says so, and it is not accepted.
func TestNotifyRefusesABodyOverTheCap(t *testing.T) {
	t.Parallel()
	body := `{"event_id":"evt_1","recipient_user_id":"user_1","pad":"` + strings.Repeat("x", 1<<20) + `"}`

	recorder := postNotify(t, &fakeIngestion{}, body)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
	if !strings.Contains(recorder.Body.String(), "larger than 1 MiB") {
		t.Errorf("body = %s, want the size in the message", recorder.Body)
	}
}

// A store failure is the server's problem, not the caller's: 500, and the
// error is in the log, naming the event. The event is not accepted.
func TestNotifyAnswersInternalErrorWhenTheStoreFails(t *testing.T) {
	t.Parallel()
	var lines bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&lines, nil))
	server := newServer(&fakeStore{}, &fakeIngestion{err: errors.New("the database is down")}, &fakeMetrics{}, logger)

	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder,
		httptest.NewRequest("POST", "/notify", strings.NewReader(wellFormed)))

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusInternalServerError)
	}
	if !strings.Contains(lines.String(), "the database is down") {
		t.Errorf("the failure is not in the log:\n%s", lines.String())
	}
	// The event is named: an event the service lost has to be findable.
	failure := logLine(t, lines.String(), "accepting an event")
	if !strings.Contains(failure, `"event_id":"evt_1"`) {
		t.Errorf("the failure does not name the event:\n%s", failure)
	}
}

// wellFormed is an event the ingestion accepts.
const wellFormed = `{"event_id":"evt_1","recipient_user_id":"user_1",` +
	`"title":"Fall detected, Room 14","body":"Mrs. Hansen, please check immediately",` +
	`"priority":"high","occurred_at":"2026-05-23T18:53:49Z"}`

// postNotify sends an event to the server and returns what it answered.
func postNotify(t *testing.T, fake *fakeIngestion, body string) *httptest.ResponseRecorder {
	t.Helper()
	logger := quietLogger()
	server := newServer(&fakeStore{}, fake, &fakeMetrics{}, logger)

	request := httptest.NewRequest("POST", "/notify", strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	return recorder
}
