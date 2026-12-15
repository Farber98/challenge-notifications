package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"testing"
	"time"
)

// The service runs in UTC, so the log lines carry it.
func TestTheServiceRunsInUTC(t *testing.T) {
	t.Parallel()
	if time.Local != time.UTC {
		t.Errorf("the local zone = %v, want UTC", time.Local)
	}
}

// The server dying is an error the process must report, not a clean stop.
func TestServeReportsTheErrorTheServerDiedWith(t *testing.T) {
	t.Parallel()
	listener := listen(t)
	listener.Close()
	server := &http.Server{Handler: http.NewServeMux()}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	err := serve(ctx, server, listener)
	if err == nil {
		t.Fatal("serve() = nil, want the error the server died with")
	}
	if !errors.Is(err, net.ErrClosed) {
		t.Errorf("serve() = %v, want the accept error", err)
	}
}

// A cancelled context is a clean stop, not a failure.
func TestServeReturnsNothingWhenTheContextEnds(t *testing.T) {
	t.Parallel()
	listener := listen(t)
	server := &http.Server{Handler: http.NewServeMux()}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if err := serve(ctx, server, listener); err != nil {
		t.Errorf("serve() = %v, want nil", err)
	}
}

// listen opens a port the test owns.
func listen(t *testing.T) net.Listener {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	t.Cleanup(func() { listener.Close() })
	return listener
}
