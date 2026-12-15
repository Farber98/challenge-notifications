package gateway_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Farber98/challenge-notifications/internal/gateway"
)

// The push carries the device and the event under the names the provider
// reads, so the gateway knows what to deliver and to whom.
func TestThePushBodyCarriesTheDeviceAndTheEvent(t *testing.T) {
	t.Parallel()
	bodies := make(chan map[string]any, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var fields map[string]any
		if err := json.NewDecoder(r.Body).Decode(&fields); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		bodies <- fields
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	client := gateway.New(gateway.Options{BaseURL: server.URL, Timeout: time.Second})
	want := map[string]any{
		"device_token": "tok_a",
		"platform":     "ios",
		"event_id":     "evt_1",
		"title":        "Fall detected, Room 14",
		"body":         "Mrs. Hansen, please check immediately",
		"priority":     "high",
	}
	if _, err := client.Push(t.Context(), gateway.Push{
		DeviceToken: "tok_a",
		Platform:    "ios",
		EventID:     "evt_1",
		Title:       "Fall detected, Room 14",
		Body:        "Mrs. Hansen, please check immediately",
		Priority:    "high",
	}); err != nil {
		t.Fatalf("Push: %v", err)
	}

	select {
	case got := <-bodies:
		if !maps.Equal(got, want) {
			t.Errorf("the body = %v, want %v", got, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the gateway got no body")
	}
}

// The push body carries the callback URL, so the provider knows where to
// send the delivery confirmation.
func TestThePushBodyCarriesTheCallbackURL(t *testing.T) {
	t.Parallel()
	bodies := make(chan map[string]any, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var fields map[string]any
		if err := json.NewDecoder(r.Body).Decode(&fields); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		bodies <- fields
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	const callback = "http://service:8080/devices/confirm"
	client := gateway.New(gateway.Options{BaseURL: server.URL, Timeout: time.Second, CallbackURL: callback})
	if _, err := client.Push(t.Context(), gateway.Push{DeviceToken: "tok_a"}); err != nil {
		t.Fatalf("Push: %v", err)
	}

	select {
	case got := <-bodies:
		if got["callback_url"] != callback {
			t.Errorf("callback_url = %v, want %q", got["callback_url"], callback)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the gateway got no body")
	}
}

// The request reaches the provider's push path and says it is JSON.
func TestTheRequestReachesThePushPathAndSaysItIsJSON(t *testing.T) {
	t.Parallel()
	paths := make(chan string, 1)
	types := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths <- r.URL.Path
		types <- r.Header.Get("Content-Type")
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	client := gateway.New(gateway.Options{BaseURL: server.URL, Timeout: time.Second})
	if _, err := client.Push(t.Context(), gateway.Push{DeviceToken: "tok_a"}); err != nil {
		t.Fatalf("Push: %v", err)
	}

	if got := <-paths; got != "/push" {
		t.Errorf("path = %q, want /push", got)
	}
	if got := <-types; got != "application/json" {
		t.Errorf("content type = %q, want application/json", got)
	}
}

// A base URL with a trailing slash still reaches the push endpoint.
func TestABaseURLWithATrailingSlashStillReachesThePushEndpoint(t *testing.T) {
	t.Parallel()
	paths := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths <- r.URL.Path
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	client := gateway.New(gateway.Options{BaseURL: server.URL + "/", Timeout: time.Second})
	if _, err := client.Push(t.Context(), gateway.Push{DeviceToken: "tok_a"}); err != nil {
		t.Fatalf("Push: %v", err)
	}
	if got := <-paths; got != "/push" {
		t.Errorf("path = %q, want /push", got)
	}
}

// A base URL that cannot be parsed is an error, not a push: the request
// cannot be built, and the caller has to be told.
func TestAPushToABaseURLThatCannotBeParsedIsAnError(t *testing.T) {
	t.Parallel()
	client := gateway.New(gateway.Options{BaseURL: "http://exa mple", Timeout: time.Second})

	if _, err := client.Push(t.Context(), gateway.Push{DeviceToken: "tok_a"}); err == nil {
		t.Fatal("Push returned no error, want the base URL's")
	}
}

// The ledger read against a base URL that cannot be parsed is an error too:
// an empty list would say the provider took nothing.
func TestALedgerReadFromABaseURLThatCannotBeParsedIsAnError(t *testing.T) {
	t.Parallel()
	client := gateway.New(gateway.Options{BaseURL: "http://exa mple", Timeout: time.Second})

	if _, err := client.Attempts(t.Context()); err == nil {
		t.Fatal("Attempts returned no error, want the base URL's")
	}
}

// The client reports the status the gateway answered with.
func TestTheClientReportsTheGatewayStatus(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()

	client := gateway.New(gateway.Options{BaseURL: server.URL, Timeout: time.Second})
	res, err := client.Push(t.Context(), gateway.Push{DeviceToken: "tok_a"})
	if err != nil {
		t.Fatalf("Push: %v", err)
	}
	if res.Status != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want %d", res.Status, http.StatusServiceUnavailable)
	}
}

// The client reads the delay a rate-limited gateway asks for.
func TestTheClientReadsTheRetryAfter(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()

	client := gateway.New(gateway.Options{BaseURL: server.URL, Timeout: time.Second})
	res, err := client.Push(t.Context(), gateway.Push{DeviceToken: "tok_a"})
	if err != nil {
		t.Fatalf("Push: %v", err)
	}
	if res.RetryAfter != time.Second {
		t.Errorf("retry after = %s, want 1s", res.RetryAfter)
	}
}

// The client reports the status the provider answered with, even when the
// body breaks: the provider answered, and reporting no answer would retry a
// push it already took.
func TestTheClientReportsTheStatusWhenTheBodyBreaks(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("short"))
	}))
	defer server.Close()
	// The server complains about the truncated body; that is the point.
	server.Config.ErrorLog = log.New(io.Discard, "", 0)

	client := gateway.New(gateway.Options{BaseURL: server.URL, Timeout: time.Second})
	res, err := client.Push(t.Context(), gateway.Push{DeviceToken: "tok_a"})
	if err != nil {
		t.Fatalf("Push: %v, want the status the provider answered with", err)
	}
	if res.Status != http.StatusAccepted {
		t.Errorf("status = %d, want %d", res.Status, http.StatusAccepted)
	}
}

// The client gives up at its own timeout, not at the gateway's.
func TestTheClientGivesUpAtItsOwnTimeout(t *testing.T) {
	t.Parallel()
	// The gateway answers after its own delay. The client must give up
	// before that, on the deadline it carries itself.
	const gatewayDelay = 500 * time.Millisecond
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(gatewayDelay)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	client := gateway.New(gateway.Options{BaseURL: server.URL, Timeout: 50 * time.Millisecond})
	_, err := client.Push(t.Context(), gateway.Push{DeviceToken: "tok_a"})
	if err == nil {
		t.Fatal("Push returned no error, want the timeout")
	}
	// The deadline exceeded is the client's own: the gateway would have
	// answered with a 202, and no error would have come at all.
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want the deadline exceeded", err)
	}
}

// The client reads the provider's log and reports what the provider wrote.
func TestTheClientReadsTheProvidersLog(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"attempts": [
			{"event_id": "evt_1", "token": "tok_a", "status": 202, "received_at": 100.5},
			{"event_id": "evt_2", "token": "tok_b", "status": 500, "received_at": 101.0}
		]}`))
	}))
	defer server.Close()

	client := gateway.New(gateway.Options{BaseURL: server.URL, Timeout: time.Second})
	got, err := client.Attempts(t.Context())
	if err != nil {
		t.Fatalf("Attempts: %v", err)
	}
	want := []gateway.Attempt{
		{EventID: "evt_1", Token: "tok_a", Status: 202},
		{EventID: "evt_2", Token: "tok_b", Status: 500},
	}
	if !slices.Equal(got, want) {
		t.Errorf("attempts = %+v, want %+v", got, want)
	}
}

// The client reads the provider's log at the path the log lives at.
func TestTheClientReadsTheProvidersLogPath(t *testing.T) {
	t.Parallel()
	paths := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths <- r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"attempts": []}`))
	}))
	defer server.Close()

	client := gateway.New(gateway.Options{BaseURL: server.URL, Timeout: time.Second})
	if _, err := client.Attempts(t.Context()); err != nil {
		t.Fatalf("Attempts: %v", err)
	}
	if got := <-paths; got != "/_stats" {
		t.Errorf("path = %q, want /_stats", got)
	}
}

// A push the provider logged without answering it has no numeric status:
// the client reads it as zero, the same zero the store uses for a pair whose
// push got no answer.
func TestAnAttemptTheProviderHeldHasNoStatus(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"attempts": [
			{"event_id": "evt_1", "token": "tok_a", "status": "dropped"}
		]}`))
	}))
	defer server.Close()

	client := gateway.New(gateway.Options{BaseURL: server.URL, Timeout: time.Second})
	got, err := client.Attempts(t.Context())
	if err != nil {
		t.Fatalf("Attempts: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("attempts = %d, want the one the provider logged", len(got))
	}
	if got[0].Status != 0 {
		t.Errorf("status = %d, want 0: the provider never answered it", got[0].Status)
	}
}

// A status the client cannot read fails the read: it must not read as "not
// accepted", because that resends a push the provider took.
func TestAStatusTheClientCannotReadFailsTheRead(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"attempts": [
			{"event_id": "evt_1", "token": "tok_a", "status": {"code": 202}}
		]}`))
	}))
	defer server.Close()

	client := gateway.New(gateway.Options{BaseURL: server.URL, Timeout: time.Second})
	if _, err := client.Attempts(t.Context()); err == nil {
		t.Fatal("Attempts returned no error, want the status it cannot read")
	}
}

// A log the provider does not answer is an error, not an empty list: an
// empty list would say the provider took nothing.
func TestALogTheProviderDoesNotAnswerIsAnError(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	client := gateway.New(gateway.Options{BaseURL: server.URL, Timeout: time.Second})
	if _, err := client.Attempts(t.Context()); err == nil {
		t.Fatal("Attempts returned no error, want the provider's answer")
	}
}

// A ledger read that fails gives its connection back: the recovery asks again
// and again while the provider is down.
func TestAFailedLedgerReadGivesItsConnectionBack(t *testing.T) {
	t.Parallel()
	var connections atomic.Int64
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		// The body matters: a response without one can be reused whatever
		// the client does with it.
		_, _ = w.Write([]byte(`{"error":"the log is unavailable"}`))
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	defer server.Close()

	client := gateway.New(gateway.Options{BaseURL: server.URL, Timeout: time.Second})
	for range 2 {
		if _, err := client.Attempts(t.Context()); err == nil {
			t.Fatal("Attempts returned no error, want the provider's answer")
		}
	}

	if got := connections.Load(); got != 1 {
		t.Errorf("the server saw %d connections for two failed reads, want one", got)
	}
}

// A status the provider wrote as a word is that number: an accepted push
// must not read as one that was never answered.
func TestAStatusTheProviderWroteAsAWordIsThatNumber(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"attempts": [
			{"event_id": "evt_1", "token": "tok_a", "status": "202"}
		]}`))
	}))
	defer server.Close()

	client := gateway.New(gateway.Options{BaseURL: server.URL, Timeout: time.Second})
	got, err := client.Attempts(t.Context())
	if err != nil {
		t.Fatalf("Attempts: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("attempts = %d, want the one the provider logged", len(got))
	}
	if got[0].Status != 202 {
		t.Errorf("status = %d, want 202: the provider wrote the number as a word", got[0].Status)
	}
}

// A status of null is no status: the provider logged the request without
// answering it, which is the same as a word.
func TestANullStatusHasNoNumber(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"attempts": [
			{"event_id": "evt_1", "token": "tok_a", "status": null}
		]}`))
	}))
	defer server.Close()

	client := gateway.New(gateway.Options{BaseURL: server.URL, Timeout: time.Second})
	got, err := client.Attempts(t.Context())
	if err != nil {
		t.Fatalf("Attempts: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("attempts = %d, want the one the provider logged", len(got))
	}
	if got[0].Status != 0 {
		t.Errorf("status = %d, want 0: the provider never answered it", got[0].Status)
	}
}

// A log without the list is a shape we do not understand: it fails the read
// rather than reading as an empty log.
func TestALogWithoutAnAttemptsListFailsTheRead(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"expired_tokens": []}`))
	}))
	defer server.Close()

	client := gateway.New(gateway.Options{BaseURL: server.URL, Timeout: time.Second})
	if _, err := client.Attempts(t.Context()); err == nil {
		t.Fatal("Attempts returned no error, want the log it cannot read")
	}
}

// The push drains the body, so the connection goes back to the pool: two
// pushes to one gateway share one connection.
func TestTwoPushesShareOneConnection(t *testing.T) {
	t.Parallel()
	var connections atomic.Int64
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"message_id":"msg_1"}`))
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	defer server.Close()

	client := gateway.New(gateway.Options{BaseURL: server.URL, Timeout: time.Second})
	for range 2 {
		if _, err := client.Push(t.Context(), gateway.Push{DeviceToken: "tok_a"}); err != nil {
			t.Fatalf("Push: %v", err)
		}
	}

	if got := connections.Load(); got != 1 {
		t.Errorf("the server saw %d connections for two pushes, want one", got)
	}
}
