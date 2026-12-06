//go:build integration

package store_test

import (
	"testing"

	"github.com/Farber98/challenge-notifications/internal/store"
	"github.com/Farber98/challenge-notifications/internal/testdb"
)

func TestMigrateIsIdempotent(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	if err := store.Migrate(t.Context(), db); err != nil {
		t.Fatalf("running the migrations again: %v", err)
	}
}
