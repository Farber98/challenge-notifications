package store_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Farber98/challenge-notifications/internal/store"
)

// A DSN that cannot be parsed cannot work later either, so it must not be
// retried.
func TestConnectFailsFastOnABadDSN(t *testing.T) {
	t.Parallel()
	start := time.Now()
	_, err := store.Connect(t.Context(),
		"postgres://teton:teton@localhost/teton?sslmode=nonsense", 32)
	if err == nil {
		t.Fatal("Connect accepted a DSN that cannot be parsed")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("Connect took %v, want it to fail without retrying", elapsed)
	}
}

// A cancelled context ends the wait with the context's own error, so the
// caller is not told the database was unreachable.
func TestConnectStopsWhenTheContextIsCancelled(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	// The context is already cancelled, so the pool never dials: the
	// address is one nothing listens on.
	_, err := store.Connect(ctx,
		"postgres://teton:teton@127.0.0.1:1/teton?sslmode=disable", 32)
	if err != context.Canceled {
		t.Errorf("err = %v, want context.Canceled", err)
	}
}

// The service retries while the database is still starting: the wait is
// what keeps a container that starts before its database from dying.
func TestConnectRetriesWhileTheDatabaseIsDown(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	defer listener.Close()

	// The listener accepts and closes: the Postgres handshake never
	// starts, so the ping fails with a transport error, not with a
	// refusal from the server.
	var attempts atomic.Int64
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			attempts.Add(1)
			conn.Close()
		}
	}()

	// The retry interval is a second, so the deadline leaves room for two
	// attempts and for a loaded machine to be slow between them.
	ctx, cancel := context.WithTimeout(t.Context(), 2500*time.Millisecond)
	defer cancel()

	_, err = store.Connect(ctx, "postgres://teton:teton@"+listener.Addr().String()+"/teton?sslmode=disable", 32)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want the wait to end with the deadline", err)
	}
	if got := attempts.Load(); got < 2 {
		t.Errorf("the pool tried %d times, want it to keep retrying", got)
	}
}

// A pool size below one is refused: sql.DB reads zero as no limit at all,
// and an unbounded pool is no bound.
func TestConnectRefusesAPoolSizeBelowOne(t *testing.T) {
	t.Parallel()
	_, err := store.Connect(t.Context(),
		"postgres://teton:teton@localhost/teton?sslmode=disable", 0)
	if err == nil {
		t.Fatal("Connect accepted a pool size of zero")
	}
	if !strings.Contains(err.Error(), "pool size") {
		t.Errorf("err = %v, want the error to name the pool size", err)
	}
}
