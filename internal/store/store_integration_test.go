//go:build integration

package store_test

import (
	"errors"
	"testing"
	"time"

	"github.com/Farber98/challenge-notifications/internal/store"
	"github.com/Farber98/challenge-notifications/internal/testdb"
	"github.com/jackc/pgx/v5/pgconn"
)

// Connect is the service's startup path: it returns a pool that works.
func TestConnectReturnsAWorkingPool(t *testing.T) {
	t.Parallel()
	db, err := store.Connect(t.Context(), testdb.URL(t, "postgres"), 32)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer db.Close()

	if err := db.PingContext(t.Context()); err != nil {
		t.Errorf("pinging the pool: %v", err)
	}
}

// The pool's ceiling is the size it was given: sql.DB opens as many
// connections as it is asked for, and an unbounded pool is a requirement we
// do not meet.
func TestConnectBoundsThePool(t *testing.T) {
	t.Parallel()
	db, err := store.Connect(t.Context(), testdb.URL(t, "postgres"), 7)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer db.Close()

	if got := db.Stats().MaxOpenConnections; got != 7 {
		t.Errorf("max open connections = %d, want 7", got)
	}
}

// A database that does not exist is the server refusing us, not a server
// that is still starting: Connect gives up at once instead of waiting.
func TestConnectFailsFastWhenTheServerRefuses(t *testing.T) {
	t.Parallel()
	start := time.Now()
	_, err := store.Connect(t.Context(), testdb.URL(t, "no_such_database"), 32)
	if err == nil {
		t.Fatal("Connect accepted a database that does not exist")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("Connect took %v, want it to fail without waiting", elapsed)
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		t.Errorf("err = %v, want the server's refusal", err)
	}
}
