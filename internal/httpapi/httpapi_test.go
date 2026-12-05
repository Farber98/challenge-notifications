package httpapi_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Farber98/challenge-notifications/internal/deviceregistry"
	"github.com/Farber98/challenge-notifications/internal/httpapi"
	"github.com/Farber98/challenge-notifications/internal/ingestion"
	"github.com/Farber98/challenge-notifications/internal/store"
)

// fakeStore answers with a fixed device.
type fakeStore struct {
	device   store.Device
	err      error
	panics   bool
	userID   string
	token    string
	platform string
}

func (f *fakeStore) RegisterDevice(ctx context.Context, userID, token, platform string) (store.Device, error) {
	if f.panics {
		panic("boom")
	}
	f.userID, f.token, f.platform = userID, token, platform
	return f.device, f.err
}

func (f *fakeStore) RemoveDevice(ctx context.Context, token string) error {
	f.token = token
	return f.err
}

// fakeIngestion records what the ingestion was asked to store.
type fakeIngestion struct {
	event  store.Event
	err    error
	called bool
}

func (f *fakeIngestion) AcceptEvent(ctx context.Context, ev store.Event) (store.AcceptResult, error) {
	f.called = true
	f.event = ev
	return store.AcceptResult{}, f.err
}

// newServer builds the surface with both services over the given stores.
func newServer(devices *fakeStore, events *fakeIngestion, log *slog.Logger) *httpapi.Server {
	return httpapi.New(deviceregistry.New(devices, log), ingestion.New(events, log), log)
}

// A panicking handler answers 500, and the request still reaches the log.
func TestAPanickingHandlerAnswers500(t *testing.T) {
	t.Parallel()
	var lines bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&lines, nil))
	server := newServer(&fakeStore{panics: true}, &fakeIngestion{}, logger)

	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder,
		httptest.NewRequest("POST", "/devices", strings.NewReader(`{"user_id":"u","token":"t"}`)))

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusInternalServerError)
	}
	if !strings.Contains(lines.String(), `"msg":"request"`) {
		t.Errorf("the request never reached the log:\n%s", lines.String())
	}
	if !strings.Contains(lines.String(), `"status":500`) {
		t.Errorf("the logged status is not the 500 the client got:\n%s", lines.String())
	}
}

// The request log names the route pattern, not the path: the path carries
// the device token.
func TestRequestLogNamesTheRoute(t *testing.T) {
	t.Parallel()
	var lines bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&lines, nil))
	server := newServer(&fakeStore{}, &fakeIngestion{}, logger)

	server.Handler().ServeHTTP(httptest.NewRecorder(),
		httptest.NewRequest("DELETE", "/devices/tok_a", nil))

	request := logLine(t, lines.String(), "request")
	if !strings.Contains(request, `"route":"DELETE /devices/{token}"`) {
		t.Errorf("the log does not name the route:\n%s", request)
	}
	if strings.Contains(request, `"path"`) {
		t.Errorf("the log carries the path:\n%s", request)
	}
	if strings.Contains(request, "tok_a") {
		t.Errorf("the log carries the token:\n%s", request)
	}
}

// logLine returns the line the logger wrote for one message.
func logLine(t *testing.T, lines, message string) string {
	t.Helper()
	for line := range strings.SplitSeq(lines, "\n") {
		if strings.Contains(line, `"msg":"`+message+`"`) {
			return line
		}
	}
	t.Fatalf("the log has no %q line:\n%s", message, lines)
	return ""
}

// quietLogger keeps the service's log lines out of the test output.
func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
