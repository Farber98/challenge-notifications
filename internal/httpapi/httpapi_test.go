package httpapi_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Farber98/challenge-notifications/internal/delivery"
	"github.com/Farber98/challenge-notifications/internal/deviceregistry"
	"github.com/Farber98/challenge-notifications/internal/httpapi"
	"github.com/Farber98/challenge-notifications/internal/ingestion"
	"github.com/Farber98/challenge-notifications/internal/observability"
	"github.com/Farber98/challenge-notifications/internal/store"
)

// fakeStore answers with a fixed device.
type fakeStore struct {
	device      store.Device
	err         error
	panics      bool
	userID      string
	token       string
	platform    string
	deadline    time.Time
	hasDeadline bool
}

func (f *fakeStore) RegisterDevice(ctx context.Context, userID, token, platform string) (store.Device, error) {
	if f.panics {
		panic("boom")
	}
	f.userID, f.token, f.platform = userID, token, platform
	f.deadline, f.hasDeadline = ctx.Deadline()
	return f.device, f.err
}

func (f *fakeStore) RemoveDevice(ctx context.Context, token string) error {
	f.token = token
	f.deadline, f.hasDeadline = ctx.Deadline()
	return f.err
}

// fakeIngestion records what the ingestion was asked to store.
type fakeIngestion struct {
	event  store.Event
	err    error
	called bool
	delay  time.Duration
}

func (f *fakeIngestion) AcceptEvent(ctx context.Context, ev store.Event) (store.AcceptResult, error) {
	f.called = true
	f.event = ev
	if f.delay > 0 {
		time.Sleep(f.delay)
	}
	return store.AcceptResult{}, f.err
}

// fakeConfirmations answers every confirmation, or fails when it is told to.
type fakeConfirmations struct {
	err error
}

func (f *fakeConfirmations) Confirm(ctx context.Context, c delivery.Confirmation) (bool, error) {
	if f.err != nil {
		return false, f.err
	}
	return true, nil
}

// fakeTraces answers with a fixed trace, or fails when it is told to.
type fakeTraces struct {
	trace       store.EventTrace
	err         error
	eventID     string
	deadline    time.Time
	hasDeadline bool
}

func (f *fakeTraces) Trace(ctx context.Context, eventID string) (store.EventTrace, error) {
	f.eventID = eventID
	f.deadline, f.hasDeadline = ctx.Deadline()
	if f.err != nil {
		return store.EventTrace{}, f.err
	}
	return f.trace, nil
}

// fakeMetrics records what the surface told the metrics, and serves a fixed
// body for the metrics endpoint.
type fakeMetrics struct {
	mu       sync.Mutex
	method   string
	route    string
	status   int
	duration time.Duration
	counted  bool
}

func (f *fakeMetrics) Request(method, route string, status int, d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.method, f.route, f.status, f.duration, f.counted = method, route, status, d, true
}

func (f *fakeMetrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = w.Write([]byte("# a metric\n"))
	})
}

// NoTarget, Push, Retry, InFlight, Latency and Wait are the other
// capabilities' metrics. The surface counts the requests; the delivery and
// the ingestion do the rest, and their own tests cover them.
func (f *fakeMetrics) NoTarget() {}

func (f *fakeMetrics) Push(outcome observability.PushOutcome, d time.Duration) {}

func (f *fakeMetrics) Retry(reason observability.RetryReason) {}

func (f *fakeMetrics) InFlight(delta int) {}

func (f *fakeMetrics) Latency(d time.Duration) {}

func (f *fakeMetrics) Wait(d time.Duration) {}

// newServer builds the surface over the given stores, with a fake for the
// confirmations and the traces.
func newServer(devices *fakeStore, events *fakeIngestion, metrics *fakeMetrics, log *slog.Logger) *httpapi.Server {
	return httpapi.New(deviceregistry.New(devices, log), ingestion.New(events, metrics, log),
		&fakeConfirmations{}, &fakeTraces{}, metrics, log)
}

// The request is counted with its route and its status.
func TestARequestCountsItsRouteAndStatus(t *testing.T) {
	t.Parallel()
	metrics := &fakeMetrics{}
	server := newServer(&fakeStore{}, &fakeIngestion{}, metrics, quietLogger())

	server.Handler().ServeHTTP(httptest.NewRecorder(),
		httptest.NewRequest("POST", "/notify",
			strings.NewReader(`{"event_id":"evt_1","recipient_user_id":"user_1"}`)))

	if !metrics.counted {
		t.Fatal("the request was not counted")
	}
	if metrics.route != "POST /notify" {
		t.Errorf("route = %q, want %q", metrics.route, "POST /notify")
	}
	if metrics.status != http.StatusAccepted {
		t.Errorf("status = %d, want %d", metrics.status, http.StatusAccepted)
	}
}

// The request's duration reaches the metrics, and it covers the work the
// request did.
func TestARequestTimesItsDuration(t *testing.T) {
	t.Parallel()
	metrics := &fakeMetrics{}
	events := &fakeIngestion{delay: 5 * time.Millisecond}
	server := newServer(&fakeStore{}, events, metrics, quietLogger())

	server.Handler().ServeHTTP(httptest.NewRecorder(),
		httptest.NewRequest("POST", "/notify",
			strings.NewReader(`{"event_id":"evt_1","recipient_user_id":"user_1"}`)))

	if !metrics.counted {
		t.Fatal("the request was not counted")
	}
	if metrics.duration < 5*time.Millisecond {
		t.Errorf("the duration = %v, want the time the request took", metrics.duration)
	}
}

// A request that matched no route is counted under one route and carries no
// method, so a client cannot make a new series with each method it sends.
func TestARequestThatMatchedNoRouteIsCountedWithoutItsMethod(t *testing.T) {
	t.Parallel()
	metrics := &fakeMetrics{}
	server := newServer(&fakeStore{}, &fakeIngestion{}, metrics, quietLogger())

	server.Handler().ServeHTTP(httptest.NewRecorder(),
		httptest.NewRequest("FOOBAR", "/notify", nil))

	if metrics.route != "unmatched" {
		t.Errorf("route = %q, want %q", metrics.route, "unmatched")
	}
	if metrics.method != "" {
		t.Errorf("method = %q, want none", metrics.method)
	}
}

// The metrics endpoint serves what the metrics serve.
func TestTheMetricsEndpointServesTheExposition(t *testing.T) {
	t.Parallel()
	metrics := &fakeMetrics{}
	server := newServer(&fakeStore{}, &fakeIngestion{}, metrics, quietLogger())

	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
	if !strings.Contains(recorder.Body.String(), "# a metric") {
		t.Errorf("the body is not the exposition:\n%s", recorder.Body.String())
	}
}

// A panicking handler answers 500, and the request still reaches the log.
func TestAPanickingHandlerAnswers500(t *testing.T) {
	t.Parallel()
	var lines bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&lines, nil))
	server := newServer(&fakeStore{panics: true}, &fakeIngestion{}, &fakeMetrics{}, logger)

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
// the device token. A request that named no event carries no event id.
func TestRequestLogNamesTheRoute(t *testing.T) {
	t.Parallel()
	var lines bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&lines, nil))
	server := newServer(&fakeStore{}, &fakeIngestion{}, &fakeMetrics{}, logger)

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
	if strings.Contains(request, "event_id") {
		t.Errorf("the log carries an event id the request never named:\n%s", request)
	}
}

// The access line of a notify names the event the request carried, whether
// the request was accepted or refused: the upstream asks which event was
// lost, and the line has to answer.
func TestTheAccessLineNamesTheEvent(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		events  *fakeIngestion
		body    string
		eventID string
	}{
		{
			name:    "the request was accepted",
			events:  &fakeIngestion{},
			body:    `{"event_id":"evt_1","recipient_user_id":"user_1"}`,
			eventID: "evt_1",
		},
		{
			name:    "the request was refused",
			events:  &fakeIngestion{err: ingestion.ErrInvalidRequest},
			body:    `{"event_id":"evt_2","recipient_user_id":"user_1"}`,
			eventID: "evt_2",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var lines bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&lines, nil))
			server := newServer(&fakeStore{}, tc.events, &fakeMetrics{}, logger)

			server.Handler().ServeHTTP(httptest.NewRecorder(),
				httptest.NewRequest("POST", "/notify", strings.NewReader(tc.body)))

			request := logLine(t, lines.String(), "request")
			if !strings.Contains(request, `"event_id":"`+tc.eventID+`"`) {
				t.Errorf("the access line does not name the event %q:\n%s", tc.eventID, request)
			}
		})
	}
}

// The panic line names the route that panicked: the line alone has to say
// which request died.
func TestThePanicLineNamesTheRoute(t *testing.T) {
	t.Parallel()
	var lines bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&lines, nil))
	server := newServer(&fakeStore{panics: true}, &fakeIngestion{}, &fakeMetrics{}, logger)

	server.Handler().ServeHTTP(httptest.NewRecorder(),
		httptest.NewRequest("POST", "/devices", strings.NewReader(`{"user_id":"u","token":"t"}`)))

	panicLine := logLine(t, lines.String(), "panic in the handler")
	if !strings.Contains(panicLine, `"route":"POST /devices"`) {
		t.Errorf("the panic line does not name the route:\n%s", panicLine)
	}
}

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
