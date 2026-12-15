package httpapi_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Farber98/challenge-notifications/internal/store"
)

func TestRegisterDevice(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 2, 14, 30, 0, 0, time.FixedZone("plus2", 2*60*60))
	fake := &fakeStore{device: store.Device{
		Token: "tok_a", UserID: "user_1", Platform: "ios", State: store.DeviceActive,
		CreatedAt: now, UpdatedAt: now,
	}}

	recorder := post(t, fake, `{"user_id":"user_1","token":"tok_a","platform":"ios"}`)
	if recorder.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d: %s", recorder.Code, http.StatusCreated, recorder.Body)
	}
	if got := recorder.Header().Get("Content-Type"); got != "application/json" {
		t.Errorf("content type = %q, want application/json", got)
	}

	// The answer is the server's: the state and the two timestamps, and
	// nothing of the request.
	want := map[string]any{
		"state":      "active",
		"created_at": now.UTC().Format(time.RFC3339Nano),
		"updated_at": now.UTC().Format(time.RFC3339Nano),
	}
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("decoding the response: %v", err)
	}
	if !maps.Equal(body, want) {
		t.Errorf("body = %v, want %v", body, want)
	}
}

// A re-registration answers 201 as well: the client cannot tell a create
// from a confirm, so the same request gets the same response.
func TestRegisterDeviceAnswersCreatedOnAConfirm(t *testing.T) {
	t.Parallel()
	created := time.Date(2026, 12, 2, 14, 30, 0, 0, time.UTC)
	fake := &fakeStore{device: store.Device{
		Token: "tok_a", UserID: "user_1", Platform: "ios", State: store.DeviceActive,
		CreatedAt: created, UpdatedAt: created.Add(time.Hour),
	}}

	recorder := post(t, fake, `{"user_id":"user_1","token":"tok_a"}`)
	if recorder.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d: %s", recorder.Code, http.StatusCreated, recorder.Body)
	}
}

func TestRegisterDeviceWithoutAUserOrAToken(t *testing.T) {
	t.Parallel()
	for _, body := range []string{`{"token":"tok_a"}`, `{"user_id":"user_1"}`} {
		recorder := post(t, &fakeStore{}, body)
		if recorder.Code != http.StatusBadRequest {
			t.Errorf("body %q: status = %d, want %d", body, recorder.Code, http.StatusBadRequest)
		}
	}
}

// A body that is not one JSON object with user_id and token is refused,
// whatever shape it takes.
func TestRegisterDeviceRefusesABodyThatIsNotOneObject(t *testing.T) {
	t.Parallel()
	for _, body := range []string{
		`null`,
		`[]`,
		`not json`,
		`{"user_id":"u","token":"t"}{"user_id":"v","token":"w"}`,
	} {
		recorder := post(t, &fakeStore{}, body)
		if recorder.Code != http.StatusBadRequest {
			t.Errorf("body %q: status = %d, want %d", body, recorder.Code, http.StatusBadRequest)
		}
	}
}

// A body over the cap says so, and it is not accepted.
func TestRegisterDeviceRefusesABodyOverTheCap(t *testing.T) {
	t.Parallel()
	body := `{"user_id":"u","token":"t","pad":"` + strings.Repeat("x", 1<<20) + `"}`

	recorder := post(t, &fakeStore{}, body)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
	if !strings.Contains(recorder.Body.String(), "larger than 1 MiB") {
		t.Errorf("body = %s, want the size in the message", recorder.Body)
	}
}

func TestRegisterDeviceRefusesATokenOwnedByAnotherUser(t *testing.T) {
	t.Parallel()
	recorder := post(t, &fakeStore{err: store.ErrConflict},
		`{"user_id":"user_2","token":"tok_a"}`)
	if recorder.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusConflict)
	}
	if !strings.Contains(recorder.Body.String(), "device_token_conflict") {
		t.Errorf("body = %s, want the conflict code", recorder.Body)
	}
}

// The body reaches the store as it was sent: the fields are not swapped and
// the platform is not rewritten.
func TestRegisterDevicePassesTheBodyToTheStore(t *testing.T) {
	t.Parallel()
	fake := &fakeStore{}
	post(t, fake, `{"user_id":"user_1","token":"tok_a","platform":"android"}`)

	if fake.userID != "user_1" {
		t.Errorf("user_id = %q, want user_1", fake.userID)
	}
	if fake.token != "tok_a" {
		t.Errorf("token = %q, want tok_a", fake.token)
	}
	if fake.platform != "android" {
		t.Errorf("platform = %q, want android", fake.platform)
	}
}

// A store failure is the server's problem, not the caller's: 500, and the
// error is in the log, naming the device.
func TestRegisterDeviceAnswersInternalErrorWhenTheStoreFails(t *testing.T) {
	t.Parallel()
	var lines bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&lines, nil))
	server := newServer(&fakeStore{err: errors.New("the database is down")}, &fakeIngestion{}, &fakeMetrics{}, logger)

	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder,
		httptest.NewRequest("POST", "/devices", strings.NewReader(`{"user_id":"u","token":"tok_a"}`)))

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusInternalServerError)
	}
	if !strings.Contains(lines.String(), "the database is down") {
		t.Errorf("the failure is not in the log:\n%s", lines.String())
	}
	// The device is named: a registration that failed names the token it
	// was about.
	failure := logLine(t, lines.String(), "registering a device")
	if !strings.Contains(failure, `"token":"tok_a"`) {
		t.Errorf("the failure does not name the device:\n%s", failure)
	}
}

// A removal is answered 204 whatever the device was: in service, already
// removed, or never registered.
func TestRemoveDeviceAnswersNoContent(t *testing.T) {
	t.Parallel()
	recorder := remove(t, &fakeStore{}, "/devices/tok_a")
	if recorder.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", recorder.Code, http.StatusNoContent, recorder.Body)
	}
	if recorder.Body.Len() != 0 {
		t.Errorf("body = %q, want none", recorder.Body)
	}
}

// The token is one path segment, decoded before the service sees it, so the
// bytes we look up are the bytes that were registered.
func TestRemoveDeviceFindsTheTokenInThePath(t *testing.T) {
	t.Parallel()
	fake := &fakeStore{}

	remove(t, fake, "/devices/tok%2Fwith%2Fslash")
	if fake.token != "tok/with/slash" {
		t.Errorf("token = %q, want the decoded segment", fake.token)
	}
}

// A store failure is the server's problem, not the caller's: 500, and the
// device is not out of service. The log names the device.
func TestRemoveDeviceAnswersInternalErrorWhenTheStoreFails(t *testing.T) {
	t.Parallel()
	var lines bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&lines, nil))
	server := newServer(&fakeStore{err: errors.New("the database is down")}, &fakeIngestion{}, &fakeMetrics{}, logger)

	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, httptest.NewRequest("DELETE", "/devices/tok_a", nil))

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d: %s", recorder.Code, http.StatusInternalServerError, recorder.Body)
	}
	if !strings.Contains(lines.String(), "the database is down") {
		t.Errorf("the failure is not in the log:\n%s", lines.String())
	}
	// The device is named: a removal that failed names the token it was
	// about.
	failure := logLine(t, lines.String(), "removing a device")
	if !strings.Contains(failure, `"token":"tok_a"`) {
		t.Errorf("the failure does not name the device:\n%s", failure)
	}
}

// The store call carries a deadline of its own, so a database that stalls
// gives its connection back.
func TestTheDevicePathGivesTheStoreADeadlineOfItsOwn(t *testing.T) {
	t.Parallel()

	fake := &fakeStore{}
	post(t, fake, `{"user_id":"user_1","token":"tok_a"}`)
	if !fake.hasDeadline {
		t.Fatal("the registration gave the store no deadline")
	}
	if left := time.Until(fake.deadline); left <= 0 {
		t.Errorf("the registration had %s left, want a deadline of its own", left)
	}

	remove(t, fake, "/devices/tok_a")
	if !fake.hasDeadline {
		t.Fatal("the removal gave the store no deadline")
	}
	if left := time.Until(fake.deadline); left <= 0 {
		t.Errorf("the removal had %s left, want a deadline of its own", left)
	}
}

// post sends a registration to the server and returns what it answered.
func post(t *testing.T, fake *fakeStore, body string) *httptest.ResponseRecorder {
	t.Helper()
	logger := quietLogger()
	server := newServer(fake, &fakeIngestion{}, &fakeMetrics{}, logger)

	request := httptest.NewRequest("POST", "/devices", strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	return recorder
}

// remove sends a removal to the server and returns what it answered.
func remove(t *testing.T, fake *fakeStore, path string) *httptest.ResponseRecorder {
	t.Helper()
	logger := quietLogger()
	server := newServer(fake, &fakeIngestion{}, &fakeMetrics{}, logger)

	request := httptest.NewRequest("DELETE", path, nil)
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	return recorder
}
