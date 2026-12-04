package store_test

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Farber98/challenge-notifications/internal/store"
)

// The pool's ceiling is set at startup: sql.DB opens as many connections as
// it is asked for, and an unbounded pool is a requirement we do not meet.
func TestConnectBoundsThePool(t *testing.T) {
	t.Parallel()
	db, err := store.Connect(context.Background(),
		"postgres://teton:teton@localhost:5432/teton?sslmode=disable")
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer db.Close()

	if got := db.Stats().MaxOpenConnections; got != 32 {
		t.Errorf("max open connections = %d, want 32", got)
	}
}

// A DSN that cannot be parsed cannot work later either, so it must not be
// retried.
func TestConnectFailsFastOnABadDSN(t *testing.T) {
	t.Parallel()
	start := time.Now()
	_, err := store.Connect(context.Background(),
		"postgres://teton:teton@localhost:5432/teton?sslmode=nonsense")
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
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := store.Connect(ctx,
		"postgres://teton:teton@localhost:5432/teton?sslmode=disable")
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

	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()

	_, err = store.Connect(ctx, "postgres://teton:teton@"+listener.Addr().String()+"/teton?sslmode=disable")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want the wait to end with the deadline", err)
	}
	if got := attempts.Load(); got < 2 {
		t.Errorf("the pool tried %d times, want it to keep retrying", got)
	}
}
