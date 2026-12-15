package httpapi_test

import (
	"bytes"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Farber98/challenge-notifications/internal/deviceregistry"
	"github.com/Farber98/challenge-notifications/internal/httpapi"
	"github.com/Farber98/challenge-notifications/internal/ingestion"
)

// The event id reaches the store as it was sent: the bytes are the identity.
func TestTheTraceHandsTheEventIdToTheStoreUnchanged(t *testing.T) {
	t.Parallel()
	traces := &fakeTraces{}
	logger := quietLogger()
	server := httpapi.New(
		deviceregistry.New(&fakeStore{}, logger),
		ingestion.New(&fakeIngestion{}, &fakeMetrics{}, logger),
		&fakeConfirmations{},
		traces,
		&fakeMetrics{},
		logger)

	server.Handler().ServeHTTP(httptest.NewRecorder(),
		httptest.NewRequest("GET", "/events/Evt_MiXeD-42", nil))

	if traces.eventID != "Evt_MiXeD-42" {
		t.Errorf("event_id = %q, want it unchanged", traces.eventID)
	}
}

// The query carries a deadline, so a database that stalls cannot hold the
// request open.
func TestTheTraceCarriesADeadline(t *testing.T) {
	t.Parallel()
	traces := &fakeTraces{}
	logger := quietLogger()
	server := httpapi.New(
		deviceregistry.New(&fakeStore{}, logger),
		ingestion.New(&fakeIngestion{}, &fakeMetrics{}, logger),
		&fakeConfirmations{},
		traces,
		&fakeMetrics{},
		logger)

	server.Handler().ServeHTTP(httptest.NewRecorder(),
		httptest.NewRequest("GET", "/events/evt_1", nil))

	if !traces.hasDeadline {
		t.Fatal("the query had no deadline")
	}
	// The deadline is 2s, not a token one: a deadline too short would fail
	// every real query.
	left := time.Until(traces.deadline)
	if left <= time.Second || left > 2*time.Second {
		t.Errorf("the deadline is %v away, want it within 2s", left)
	}
}

// A store failure answers 500, and the log names the failure.
func TestATraceThatFailsAnswers500(t *testing.T) {
	t.Parallel()
	var lines bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&lines, nil))
	server := httpapi.New(
		deviceregistry.New(&fakeStore{}, logger),
		ingestion.New(&fakeIngestion{}, &fakeMetrics{}, logger),
		&fakeConfirmations{},
		&fakeTraces{err: errors.New("the database is down")},
		&fakeMetrics{},
		logger)

	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, httptest.NewRequest("GET", "/events/evt_1", nil))

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusInternalServerError)
	}
	if !strings.Contains(lines.String(), "tracing an event") {
		t.Errorf("the log does not name the trace:\n%s", lines.String())
	}
	if !strings.Contains(lines.String(), `"error":"the database is down"`) {
		t.Errorf("the log does not name the failure in the error field:\n%s", lines.String())
	}
}
