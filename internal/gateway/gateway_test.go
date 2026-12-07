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

	client := gateway.New(server.URL, time.Second)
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

	client := gateway.New(server.URL, time.Second)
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

	client := gateway.New(server.URL+"/", time.Second)
	if _, err := client.Push(t.Context(), gateway.Push{DeviceToken: "tok_a"}); err != nil {
		t.Fatalf("Push: %v", err)
	}
	if got := <-paths; got != "/push" {
		t.Errorf("path = %q, want /push", got)
	}
}

// The client reports the status the gateway answered with.
func TestTheClientReportsTheGatewayStatus(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()

	client := gateway.New(server.URL, time.Second)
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

	client := gateway.New(server.URL, time.Second)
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

	client := gateway.New(server.URL, time.Second)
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

	client := gateway.New(server.URL, 50*time.Millisecond)
	started := time.Now()
	_, err := client.Push(t.Context(), gateway.Push{DeviceToken: "tok_a"})
	if err == nil {
		t.Fatal("Push returned no error, want the timeout")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want the deadline exceeded", err)
	}
	if waited := time.Since(started); waited >= gatewayDelay {
		t.Errorf("the client waited %s, want its own timeout", waited)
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

	client := gateway.New(server.URL, time.Second)
	for range 2 {
		if _, err := client.Push(t.Context(), gateway.Push{DeviceToken: "tok_a"}); err != nil {
			t.Fatalf("Push: %v", err)
		}
	}

	if got := connections.Load(); got != 1 {
		t.Errorf("the server saw %d connections for two pushes, want one", got)
	}
}
