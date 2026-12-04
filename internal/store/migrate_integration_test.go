//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/Farber98/challenge-notifications/internal/store"
)

func TestMigrateIsIdempotent(t *testing.T) {
	t.Parallel()
	db := testDB(t)
	if err := store.Migrate(context.Background(), db); err != nil {
		t.Fatalf("running the migrations again: %v", err)
	}
}
