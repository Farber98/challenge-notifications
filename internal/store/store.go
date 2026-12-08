// Package store holds everything durable.
//
// The schema, every SQL statement, and the migrations that build it. It is
// the only package that writes SQL.
//
// One file per table: the row type, its state and its SQL live together.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	_ "github.com/jackc/pgx/v5/stdlib"
)

// connectTimeout is how long we wait for the database to come up.
const connectTimeout = 30 * time.Second

// Store is the durable state. Every SQL statement lives here.
type Store struct {
	db *sql.DB
}

// New wraps a database handle.
func New(db *sql.DB) *Store {
	return &Store{db: db}
}

// Connect opens the database and waits for it to accept connections, so a
// database that is still starting does not kill the service.
func Connect(ctx context.Context, dsn string) (*sql.DB, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	// The pool is a ceiling, not an allocation: it opens connections on
	// demand. The workers and the request handlers share it, so a burst of
	// pushes can fill it and leave the ingest path waiting for a connection.
	// TODO: find tuning best value.
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(32)
	db.SetConnMaxLifetime(30 * time.Minute)

	if err := waitForDatabase(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// waitForDatabase pings until the database answers, the error cannot fix
// itself, or the wait runs out.
func waitForDatabase(ctx context.Context, db *sql.DB) error {
	deadline, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()

	var last error
	for attempt := 1; ; attempt++ {
		err := db.PingContext(deadline)
		if err == nil {
			return nil
		}
		last = err
		// The server refused us, or the DSN never parsed. Neither fixes
		// itself by waiting.
		if _, ok := errors.AsType[*pgconn.PgError](err); ok {
			return err
		}
		if _, ok := errors.AsType[*pgconn.ParseConfigError](err); ok {
			return err
		}
		slog.Info("waiting for the database",
			"attempt", attempt, "max_wait", connectTimeout, "error", err)
		select {
		case <-deadline.Done():
			if err := ctx.Err(); err != nil {
				return err
			}
			return fmt.Errorf("database not reachable within %s, check DATABASE_URL and that the database is reachable from this host: %w",
				connectTimeout, last)
		case <-time.After(time.Second):
		}
	}
}

// inTx runs fn in a transaction, so no call site forgets the rollback. The
// rollback after a successful commit is a no-op the database answers with
// sql.ErrTxDone.
func inTx(ctx context.Context, db *sql.DB, fn func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}
