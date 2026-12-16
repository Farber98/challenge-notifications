//go:build integration

// Package testdb gives an integration test its own database.
//
// The database is created empty, migrated with the migrations that ship, and
// dropped when the test ends, so tests do not interfere and can run in
// parallel.
package testdb

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/Farber98/challenge-notifications/internal/store"
)

// New gives the test its own database, migrated and empty.
func New(t *testing.T) *sql.DB {
	t.Helper()
	db := open(t, func(dsn string) (*sql.DB, error) {
		return sql.Open("pgx", dsn)
	})
	migrate(t, db)
	return db
}

// NewDelivery gives the test its own database and a pool that plans the
// claim without nested loops, the way the service's delivery pool does.
func NewDelivery(t *testing.T) *sql.DB {
	t.Helper()
	db := open(t, func(dsn string) (*sql.DB, error) {
		return store.ConnectDelivery(t.Context(), dsn, 32)
	})
	migrate(t, db)
	return db
}

// open creates the database and hands back a pool that reaches it.
func open(t *testing.T, connect func(dsn string) (*sql.DB, error)) *sql.DB {
	t.Helper()
	ctx := context.Background()
	// The fixture keeps its own context: the test's context is cancelled
	// before the cleanup that drops the database runs, and a cancelled
	// context would leave the database behind.

	admin, err := sql.Open("pgx", URL(t, "postgres"))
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
			t.Errorf("the test database was not dropped: %v", err)
		}
	})

	db, err := connect(URL(t, name))
	if err != nil {
		t.Fatalf("opening the test database: %v", err)
	}
	// Cleanups run last in, first out, so the pool closes before the drop:
	// Postgres refuses to drop a database that still has connections.
	t.Cleanup(func() { db.Close() })
	return db
}

// migrate builds the schema the tests write against.
func migrate(t *testing.T, db *sql.DB) {
	t.Helper()
	ctx := context.Background()
	if err := store.Migrate(ctx, db); err != nil {
		t.Fatalf("migrating the test database: %v", err)
	}
}

// Exec runs a statement in the test's own database. The statement is the
// test's own: the fixture only carries it.
func Exec(t *testing.T, db *sql.DB, query string) {
	t.Helper()
	if _, err := db.ExecContext(t.Context(), query); err != nil {
		t.Fatalf("running the statement: %v", err)
	}
}

// URL points the connection at one database on the test server.
func URL(t *testing.T, dbName string) string {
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
