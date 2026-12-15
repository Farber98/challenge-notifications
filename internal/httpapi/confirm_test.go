package httpapi_test

import (
	"bytes"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Farber98/challenge-notifications/internal/deviceregistry"
	"github.com/Farber98/challenge-notifications/internal/httpapi"
	"github.com/Farber98/challenge-notifications/internal/ingestion"
)

// A confirmation that could not be written answers 202, and the failure is
// in the log at error level, naming the delivery confirmation in the error
// field: the provider sends it once, so an error would change nothing.
func TestAConfirmationThatFailsAnswers202AndLogsTheFailure(t *testing.T) {
	t.Parallel()
	var lines bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&lines, nil))
	server := httpapi.New(
		deviceregistry.New(&fakeStore{}, logger),
		ingestion.New(&fakeIngestion{}, &fakeMetrics{}, logger),
		&fakeConfirmations{err: errors.New("the database is down")},
		&fakeTraces{},
		&fakeMetrics{},
		logger)

	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder,
		httptest.NewRequest("POST", "/devices/confirm",
			strings.NewReader(`{"event_id":"evt_1","device_token":"tok_a","delivered_at":1770000000.5,"status":"delivered"}`)))

	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusAccepted)
	}
	if !strings.Contains(lines.String(), "delivery confirmation") {
		t.Errorf("the log does not name the delivery confirmation:\n%s", lines.String())
	}
	if !strings.Contains(lines.String(), `"level":"ERROR"`) {
		t.Errorf("the log is not at error level:\n%s", lines.String())
	}
	if !strings.Contains(lines.String(), `"error":"the database is down"`) {
		t.Errorf("the log does not name the failure in the error field:\n%s", lines.String())
	}
	// The pair is named: the confirmation is lost, and a lost confirmation
	// that names no pair cannot be found.
	if !strings.Contains(lines.String(), `"event_id":"evt_1"`) || !strings.Contains(lines.String(), `"token":"tok_a"`) {
		t.Errorf("the log does not name the pair:\n%s", lines.String())
	}
}
