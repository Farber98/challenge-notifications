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

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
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
//
// maxOpen is the pool's ceiling, not an alloc. It opens connections on demand.
func Connect(ctx context.Context, dsn string, maxOpen int) (*sql.DB, error) {
	return connect(ctx, dsn, maxOpen, nil)
}

// ConnectDelivery opens the pool the claim runs on.
//
// The pool's connections are told never to plan a nested loop.
//
// The claim must not be planned by the table's statistics. They are a
// picture of the table, refreshed now and then, and a table whose queue has
// drained has a picture that says nothing is waiting. A burst lands before
// the picture is refreshed, so Postgres plans the claim as if the queue were
// still empty, and the plan it picks checks every waiting delivery against
// every waiting delivery. That does not finish inside the claim's deadline.
func ConnectDelivery(ctx context.Context, dsn string, maxOpen int) (*sql.DB, error) {
	return connect(ctx, dsn, maxOpen, func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET enable_nestloop = off")
		return err
	})
}

// connect opens the pool and runs afterConnect on every new connection.
func connect(ctx context.Context, dsn string, maxOpen int, afterConnect func(context.Context, *pgx.Conn) error) (*sql.DB, error) {
	if maxOpen < 1 {
		return nil, fmt.Errorf("the pool size must be at least 1, got %d", maxOpen)
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	var opts []stdlib.OptionOpenDB
	if afterConnect != nil {
		opts = append(opts, stdlib.OptionAfterConnect(afterConnect))
	}
	db := stdlib.OpenDB(*config, opts...)
	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxOpen)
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
