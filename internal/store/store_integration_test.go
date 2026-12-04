//go:build integration

package store_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/Farber98/challenge-notifications/internal/store"
	"github.com/jackc/pgx/v5/pgconn"
)

// Connect is the service's startup path: it returns a pool that works.
func TestConnectReturnsAWorkingPool(t *testing.T) {
	t.Parallel()
	db, err := store.Connect(context.Background(), databaseURL(t, "postgres"))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer db.Close()

	if err := db.PingContext(context.Background()); err != nil {
		t.Errorf("pinging the pool: %v", err)
	}
}

// The pool's ceiling is set at startup: sql.DB opens as many connections as
// it is asked for, and an unbounded pool is a requirement we do not meet.
func TestConnectBoundsThePool(t *testing.T) {
	t.Parallel()
	db, err := store.Connect(context.Background(), databaseURL(t, "postgres"))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer db.Close()

	if got := db.Stats().MaxOpenConnections; got != 32 {
		t.Errorf("max open connections = %d, want 32", got)
	}
}

// A database that does not exist is the server refusing us, not a server
// that is still starting: Connect gives up at once instead of waiting.
func TestConnectFailsFastWhenTheServerRefuses(t *testing.T) {
	t.Parallel()
	start := time.Now()
	_, err := store.Connect(context.Background(), databaseURL(t, "no_such_database"))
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

// testDB gives the test its own database, migrated and empty.
func testDB(t *testing.T) *sql.DB {
	t.Helper()
	ctx := context.Background()

	admin, err := sql.Open("pgx", databaseURL(t, "postgres"))
	if err != nil {
		t.Fatalf("opening the admin connection: %v", err)
	}
	t.Cleanup(func() { admin.Close() })

	name := fmt.Sprintf("teton_test_%d_%d", os.Getpid(), time.Now().UnixNano())
	if _, err := admin.ExecContext(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("creating the test database: %v", err)
	}
	t.Cleanup(func() {
		if _, err := admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+name); err != nil {
			t.Logf("dropping the test database: %v", err)
		}
	})

	db, err := sql.Open("pgx", databaseURL(t, name))
	if err != nil {
		t.Fatalf("opening the test database: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	if err := store.Migrate(ctx, db); err != nil {
		t.Fatalf("migrating the test database: %v", err)
	}
	return db
}

// databaseURL points the connection at one database on the test server.
func databaseURL(t *testing.T, dbName string) string {
	t.Helper()
	raw := os.Getenv("DATABASE_URL")
	if raw == "" {
		t.Skip("DATABASE_URL is not set")
	}
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parsing DATABASE_URL: %v", err)
	}
	u.Path = "/" + dbName
	return u.String()
}
