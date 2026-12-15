package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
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

// A configuration the service cannot use is refused: run returns the error,
// and it names the setting that is wrong.
func TestRunStopsOnAConfigurationItCannotUse(t *testing.T) {
	// The environment is read here, so the test does not run in parallel:
	// t.Setenv panics under t.Parallel().
	t.Setenv("LISTEN_ADDR", ":8080")
	t.Setenv("GATEWAY_URL", "http://localhost:9000")
	t.Setenv("CALLBACK_URL", "http://localhost:8080")
	t.Setenv("DELIVERY_WORKERS", "16")
	t.Setenv("DELIVERY_BATCH", "16")
	t.Setenv("INGEST_POOL_SIZE", "32")
	t.Setenv("DELIVERY_POOL_SIZE", "32")
	t.Setenv("DATABASE_URL", "")

	err := run(slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err == nil {
		t.Fatal("run returned no error, want the configuration's")
	}
	if !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Errorf("err = %v, want it to name DATABASE_URL", err)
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
