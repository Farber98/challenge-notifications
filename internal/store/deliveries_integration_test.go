//go:build integration

package store_test

import (
	"context"
	"database/sql"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Farber98/challenge-notifications/internal/store"
	"github.com/Farber98/challenge-notifications/internal/testdb"
)

// The depth statement is served by the index of the open rows, and it never
// scans the whole table: the sampler runs it on its interval.
func TestTheDepthStatementReadsAnIndexNotTheTable(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)

	// The statement the sampler runs, with the plan the engine gives it.
	const query = `
	EXPLAIN SELECT count(*) FROM deliveries WHERE state IN ('pending','sending');`

	rows, err := db.QueryContext(t.Context(), query)
	if err != nil {
		t.Fatalf("the statement: %v", err)
	}
	defer rows.Close()

	var plan []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("reading the plan: %v", err)
		}
		plan = append(plan, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("the plan: %v", err)
	}
	read := strings.Join(plan, "\n")

	if !strings.Contains(read, "ix_deliveries_created_at") {
		t.Errorf("the plan does not read the index of the open rows:\n%s", read)
	}
	if strings.Contains(read, "Seq Scan on deliveries") {
		t.Errorf("the plan scans the table:\n%s", read)
	}
}

// The depth statement counts the open rows: the ones waiting and the ones
// in flight, and not the ones that are done.
func TestTheDepthStatementCountsTheOpenRows(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))
	accept(t, repository, event("evt_2", "user_1"))
	accept(t, repository, event("evt_3", "user_1"))
	// One row is in flight, one is waiting and one is done.
	if _, err := db.ExecContext(ctx,
		`UPDATE deliveries SET state = 'sending' WHERE event_id = 'evt_1'`); err != nil {
		t.Fatalf("sending the row: %v", err)
	}
	if _, err := db.ExecContext(ctx,
		`UPDATE deliveries SET state = 'delivered' WHERE event_id = 'evt_3'`); err != nil {
		t.Fatalf("closing the row: %v", err)
	}

	open, err := repository.CountOpenDeliveries(ctx)
	if err != nil {
		t.Fatalf("CountOpenDeliveries: %v", err)
	}
	if open != 2 {
		t.Errorf("open = %d, want the two rows that are still open", open)
	}
}

// The oldest open row carries its age: the sampler reads it on its interval.
// Two rows are open, so the age is the older one's and not the newer one's,
// and a row that is already closed does not count.
func TestTheOldestOpenRowCarriesItsAge(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	mustRegister(t, repository, "user_2", "tok_b")
	mustRegister(t, repository, "user_3", "tok_c")
	accept(t, repository, event("evt_1", "user_1"))
	accept(t, repository, event("evt_2", "user_2"))
	accept(t, repository, event("evt_3", "user_3"))

	// One open row was accepted five minutes ago, so the age says so.
	if _, err := db.ExecContext(ctx,
		`UPDATE deliveries SET created_at = now() - interval '5 minutes'
		 WHERE event_id = 'evt_1'`); err != nil {
		t.Fatalf("backdating the row: %v", err)
	}
	// A row that landed an hour ago is not open, so it is not the oldest.
	if _, err := db.ExecContext(ctx,
		`UPDATE deliveries SET state = 'delivered', created_at = now() - interval '1 hour'
		 WHERE event_id = 'evt_3'`); err != nil {
		t.Fatalf("closing the row: %v", err)
	}

	age, err := repository.OldestOpenDeliveryAge(ctx)
	if err != nil {
		t.Fatalf("OldestOpenDeliveryAge: %v", err)
	}
	if age < 4*time.Minute || age > 6*time.Minute {
		t.Errorf("the age = %v, want the five minutes the oldest open row waited", age)
	}
}

// The oldest statement is answered by the index of the open rows alone: the
// index is on the age, so the oldest row is its first entry.
func TestTheOldestStatementReadsTheIndexNotTheTable(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)

	// The statement the sampler runs, with the plan the engine gives it.
	const query = `
	EXPLAIN SELECT COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)
	FROM deliveries WHERE state IN ('pending','sending');`

	rows, err := db.QueryContext(t.Context(), query)
	if err != nil {
		t.Fatalf("the statement: %v", err)
	}
	defer rows.Close()

	var plan []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("reading the plan: %v", err)
		}
		plan = append(plan, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("the plan: %v", err)
	}
	read := strings.Join(plan, "\n")

	if !strings.Contains(read, "Index Only Scan using ix_deliveries_created_at") {
		t.Errorf("the plan does not read the index of the open rows alone:\n%s", read)
	}
	if strings.Contains(read, "Seq Scan on deliveries") {
		t.Errorf("the plan scans the table:\n%s", read)
	}
}

// A claimed row is sending, and the claim is what counts the attempt.
func TestAClaimedRowIsSendingAndCountsTheAttempt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))

	claimed, err := repository.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 1 {
		t.Fatalf("claimed = %d rows, want the one delivery", len(claimed))
	}

	row := readDelivery(t, db, "evt_1", "tok_a")
	if row.state != string(store.DeliverySending) {
		t.Errorf("state = %q, want %q", row.state, store.DeliverySending)
	}
	if row.attempts != 1 {
		t.Errorf("attempts = %d, want 1", row.attempts)
	}
}

// The rows a crash left open are the ones a worker claimed and never
// finished.
func TestTheRowsACrashLeftOpenAreTheClaimedOnes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))

	open, err := repository.ListSending(ctx)
	if err != nil {
		t.Fatalf("ListSending: %v", err)
	}
	if len(open) != 0 {
		t.Fatalf("open = %d rows, want none: nothing was claimed", len(open))
	}

	if _, err := repository.Claim(ctx, 10); err != nil {
		t.Fatalf("Claim: %v", err)
	}

	open, err = repository.ListSending(ctx)
	if err != nil {
		t.Fatalf("ListSending: %v", err)
	}
	if len(open) != 1 {
		t.Fatalf("open = %d rows, want the claimed one", len(open))
	}
	row := open[0]
	if row.EventID != "evt_1" || row.Token != "tok_a" {
		t.Errorf("row = %+v, want the delivery", row)
	}
	if row.Attempts != 1 {
		t.Errorf("attempts = %d, want 1: the claim charges it", row.Attempts)
	}
}

// An open row carries the status of its last attempt: a crash leaves the row
// after an answer, and the recovery writes that status forward.
func TestAnOpenRowCarriesTheStatusOfItsLastAttempt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))

	if _, err := repository.Claim(ctx, 10); err != nil {
		t.Fatalf("first Claim: %v", err)
	}
	if _, err := repository.Record(ctx, "evt_1", "tok_a", store.DeliveryPending, time.Now(), store.Status(500)); err != nil {
		t.Fatalf("Record: %v", err)
	}
	if _, err := repository.Claim(ctx, 10); err != nil {
		t.Fatalf("second Claim: %v", err)
	}

	open, err := repository.ListSending(ctx)
	if err != nil {
		t.Fatalf("ListSending: %v", err)
	}
	if len(open) != 1 {
		t.Fatalf("open = %d rows, want the claimed one", len(open))
	}
	if open[0].LastStatus == nil {
		t.Errorf("last status = none, want 500: the status of its last attempt")
	} else if *open[0].LastStatus != 500 {
		t.Errorf("last status = %d, want 500: the status of its last attempt", *open[0].LastStatus)
	}
}

// A row a worker claimed and never pushed carries no status: the read gives
// none, and the write back keeps it that way.
func TestARowThatWasNeverPushedComesBackWithNoStatus(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))

	// The claim charges the attempt and marks the row sending. The push
	// never happens.
	if _, err := repository.Claim(ctx, 10); err != nil {
		t.Fatalf("Claim: %v", err)
	}

	open, err := repository.ListSending(ctx)
	if err != nil {
		t.Fatalf("ListSending: %v", err)
	}
	if len(open) != 1 {
		t.Fatalf("open = %d rows, want the claimed one", len(open))
	}
	if open[0].LastStatus != nil {
		t.Errorf("last status = %d, want none: the pair was never pushed", *open[0].LastStatus)
	}

	if _, err := repository.Record(ctx, "evt_1", "tok_a", store.DeliveryPending, time.Now(), open[0].LastStatus); err != nil {
		t.Fatalf("Record: %v", err)
	}
	row := readDelivery(t, db, "evt_1", "tok_a")
	if row.lastStatus.Valid {
		t.Errorf("last status = %d, want none: the pair was never pushed", row.lastStatus.Int64)
	}
}

// A claimed row carries what the push needs: the event's payload and the
// device's platform.
func TestAClaimedRowCarriesTheEventAndTheDevice(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	ev := event("evt_1", "user_1")
	ev.Title = "Fall detected, Room 14"
	ev.Body = "Mrs. Hansen, please check immediately"
	ev.Priority = store.PriorityHigh
	accept(t, repository, ev)

	claimed, err := repository.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 1 {
		t.Fatalf("claimed = %d rows, want the one delivery", len(claimed))
	}

	got := claimed[0]
	if got.Title != ev.Title || got.Body != ev.Body {
		t.Errorf("title and body = %q and %q, want %q and %q", got.Title, got.Body, ev.Title, ev.Body)
	}
	if got.Priority != store.PriorityHigh {
		t.Errorf("priority = %q, want %q", got.Priority, store.PriorityHigh)
	}
	if got.Platform != "ios" {
		t.Errorf("platform = %q, want ios", got.Platform)
	}
	if got.EventID != "evt_1" || got.Token != "tok_a" {
		t.Errorf("pair = %q and %q, want evt_1 and tok_a", got.EventID, got.Token)
	}
}

// A claimed row carries how long the pair has waited: the metrics count from
// it.
func TestAClaimedRowCarriesItsAge(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))
	// The event was accepted five minutes ago, so the row's age says so.
	if _, err := db.ExecContext(ctx,
		`UPDATE events SET created_at = now() - interval '5 minutes'
		 WHERE event_id = 'evt_1'`); err != nil {
		t.Fatalf("backdating the event: %v", err)
	}

	claimed, err := repository.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 1 {
		t.Fatalf("claimed = %d rows, want the one delivery", len(claimed))
	}

	age := claimed[0].Age
	if age < 4*time.Minute || age > 6*time.Minute {
		t.Errorf("the age = %v, want the five minutes the pair waited", age)
	}
}

// Two claims at once never hand the same pair to two workers.
func TestTwoConcurrentClaimsNeverReturnTheSamePair(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	mustRegister(t, repository, "user_1", "tok_b")
	mustRegister(t, repository, "user_2", "tok_c")
	accept(t, repository, event("evt_1", "user_1"))
	accept(t, repository, event("evt_2", "user_2"))

	var mu sync.Mutex
	seen := map[string]int{}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			claimed, err := repository.Claim(ctx, 2)
			if err != nil {
				t.Errorf("Claim: %v", err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			for _, c := range claimed {
				seen[c.EventID+"/"+c.Token]++
			}
		})
	}
	wg.Wait()

	for pair, count := range seen {
		if count != 1 {
			t.Errorf("pair %s was claimed %d times, want once", pair, count)
		}
	}
	if len(seen) != 3 {
		t.Errorf("claimed pairs = %d, want the three deliveries", len(seen))
	}
}

// A claim does not wait for a row another worker holds.
func TestAClaimSkipsARowAnotherWorkerHolds(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	mustRegister(t, repository, "user_2", "tok_b")
	accept(t, repository, event("evt_1", "user_1"))
	accept(t, repository, event("evt_2", "user_2"))

	// Another transaction holds the first event's row.
	hold, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = hold.Rollback() }()
	if _, err := hold.ExecContext(ctx,
		`SELECT 1 FROM deliveries WHERE event_id = $1 AND token = $2 FOR UPDATE`, "evt_1", "tok_a"); err != nil {
		t.Fatalf("holding the row: %v", err)
	}

	// The claim has a short deadline: waiting for the held row would
	// exceed it.
	short, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	claimed, err := repository.Claim(short, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 1 || claimed[0].EventID != "evt_2" {
		t.Errorf("claimed = %+v, want the other event's row", claimed)
	}
}

// A row that is not pending is not claimed.
func TestARowThatIsNotPendingIsNotClaimed(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))
	setState(t, db, "evt_1", "tok_a", string(store.DeliveryDelivered))

	claimed, err := repository.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 0 {
		t.Errorf("claimed = %d rows, want none", len(claimed))
	}
}

// A high-priority event is claimed before normal-priority work that waits.
func TestAHighPriorityEventIsClaimedFirst(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	mustRegister(t, repository, "user_2", "tok_b")
	accept(t, repository, event("evt_normal", "user_1"))
	high := event("evt_high", "user_2")
	high.Priority = store.PriorityHigh
	accept(t, repository, high)

	claimed, err := repository.Claim(ctx, 1)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 1 {
		t.Fatalf("claimed = %d rows, want one", len(claimed))
	}
	if claimed[0].EventID != "evt_high" {
		t.Errorf("claimed %q, want the high-priority event", claimed[0].EventID)
	}
}

// A high-priority event waits for its own recipient's earlier events: the
// gate has no priority exception.
func TestAHighPriorityEventWaitsForItsOwnRecipientsEarlierEvents(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))
	high := event("evt_2", "user_1")
	high.Priority = store.PriorityHigh
	accept(t, repository, high)

	claimed, err := repository.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 1 {
		t.Fatalf("claimed = %d rows, want the one open delivery", len(claimed))
	}
	if claimed[0].EventID != "evt_1" {
		t.Errorf("claimed %q, want the earlier event", claimed[0].EventID)
	}
}

// The claim's order is the priority, then the arrival, then the token.
func TestTheClaimOrderIsPriorityThenArrivalThenToken(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	mustRegister(t, repository, "user_1", "tok_b")
	mustRegister(t, repository, "user_2", "tok_c")
	mustRegister(t, repository, "user_3", "tok_d")
	accept(t, repository, event("evt_1", "user_1"))
	accept(t, repository, event("evt_3", "user_3"))
	high := event("evt_2", "user_2")
	high.Priority = store.PriorityHigh
	accept(t, repository, high)

	// The arrival is pinned, so the order does not depend on two events
	// landing in the same microsecond.
	pinned := time.Date(2026, 5, 23, 18, 53, 49, 0, time.UTC)
	pinCreatedAt(t, db, "evt_1", pinned)
	pinCreatedAt(t, db, "evt_3", pinned.Add(time.Hour))

	claimed, err := repository.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	want := []string{"evt_2/tok_c", "evt_1/tok_a", "evt_1/tok_b", "evt_3/tok_d"}
	if len(claimed) != len(want) {
		t.Fatalf("claimed = %d rows, want %d", len(claimed), len(want))
	}
	for i, c := range claimed {
		if got := c.EventID + "/" + c.Token; got != want[i] {
			t.Errorf("row %d = %s, want %s", i, got, want[i])
		}
	}
}

// The gate holds: no row of an event's successor is claimed while a row of
// that event is open.
func TestTheNextEventIsNotClaimedWhileAnEarlierOneIsOpen(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))
	accept(t, repository, event("evt_2", "user_1"))

	claimed, err := repository.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 1 {
		t.Fatalf("claimed = %d rows, want the first event's only", len(claimed))
	}
	if claimed[0].EventID != "evt_1" {
		t.Errorf("claimed %q, want evt_1", claimed[0].EventID)
	}
}

// A terminal row releases the next event for that recipient.
func TestATerminalRowReleasesTheNextEvent(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"delivered", "expired", "failed", "cancelled"} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			db := testdb.New(t)
			repository := store.New(db)

			mustRegister(t, repository, "user_1", "tok_a")
			accept(t, repository, event("evt_1", "user_1"))
			accept(t, repository, event("evt_2", "user_1"))
			setState(t, db, "evt_1", "tok_a", state)

			claimed, err := repository.Claim(ctx, 10)
			if err != nil {
				t.Fatalf("Claim: %v", err)
			}
			if len(claimed) != 1 {
				t.Fatalf("claimed = %d rows, want the next event's one", len(claimed))
			}
			if claimed[0].EventID != "evt_2" {
				t.Errorf("claimed %q, want evt_2", claimed[0].EventID)
			}
		})
	}
}

// One recipient's open event does not hold another recipient's.
func TestTwoRecipientsDoNotBlockEachOther(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	mustRegister(t, repository, "user_2", "tok_b")
	accept(t, repository, event("evt_1", "user_1"))
	accept(t, repository, event("evt_2", "user_2"))

	claimed, err := repository.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 2 {
		t.Errorf("claimed = %d rows, want one per recipient", len(claimed))
	}
}

// Two claims at once cannot take an event and its successor: the second sees
// the first's row still open.
func TestTwoConcurrentClaimsOfAnEventAndItsSuccessorReturnTheEventOnly(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))
	accept(t, repository, event("evt_2", "user_1"))

	var mu sync.Mutex
	ids := map[string]int{}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			claimed, err := repository.Claim(ctx, 10)
			if err != nil {
				t.Errorf("Claim: %v", err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			for _, c := range claimed {
				ids[c.EventID]++
			}
		})
	}
	wg.Wait()

	if ids["evt_2"] != 0 {
		t.Errorf("the successor was claimed %d times, want none", ids["evt_2"])
	}
	if ids["evt_1"] != 1 {
		t.Errorf("the first event was claimed %d times, want once", ids["evt_1"])
	}
}

// Every row of one event is claimable at once, so a recipient's devices go
// out together.
func TestEveryRowOfOneEventIsClaimableAtOnce(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	mustRegister(t, repository, "user_1", "tok_b")
	mustRegister(t, repository, "user_1", "tok_c")
	accept(t, repository, event("evt_1", "user_1"))

	claimed, err := repository.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 3 {
		t.Errorf("claimed = %d rows, want the three devices", len(claimed))
	}
}

// A row whose retry time has not come is not claimed.
func TestARowWhoseTimeHasNotPassedIsNotClaimed(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))
	setNextAttempt(t, db, "evt_1", "tok_a", time.Now().Add(time.Hour))

	claimed, err := repository.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 0 {
		t.Errorf("claimed = %d rows, want none", len(claimed))
	}
}

// A claim still returns its rows when the statistics say nothing is waiting.
// The delivery pool's connections are told never to plan it that way, so the
// claim's plan cannot be decided by a stale picture.
func TestTheClaimDoesNotDependOnTheTablesStatistics(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.NewDelivery(t)
	repository := store.New(db)

	// Every delivery here is done, and the statistics say so.
	testdb.Exec(t, db, `ALTER TABLE deliveries SET (autovacuum_enabled = false)`)
	testdb.Exec(t, db, `INSERT INTO devices (token, user_id, platform, state)
		SELECT 'tok_' || g, 'user_' || g, 'ios', 'active' FROM generate_series(1, 10000) g`)
	testdb.Exec(t, db, `INSERT INTO events (event_id, recipient_user_id, title, body, priority, occurred_at, created_at)
		SELECT 'evt_' || g, 'user_' || g, 't', 'b', 'normal', '2026-01-01', now() FROM generate_series(1, 10000) g`)
	testdb.Exec(t, db, `INSERT INTO deliveries (event_id, token, recipient_user_id, position, state, attempts, next_attempt_at)
		SELECT e.event_id, d.token, e.recipient_user_id, 1, 'delivered', 1, now()
		FROM events e JOIN devices d ON d.user_id = e.recipient_user_id`)
	testdb.Exec(t, db, `ANALYZE deliveries`)

	// A burst of waiting deliveries the statistics have not seen.
	testdb.Exec(t, db, `INSERT INTO events (event_id, recipient_user_id, title, body, priority, occurred_at, created_at)
		SELECT 'evt_p_' || g, 'user_' || g, 't', 'b', 'normal', '2026-01-01', now() FROM generate_series(1, 10000) g`)
	testdb.Exec(t, db, `INSERT INTO deliveries (event_id, token, recipient_user_id, position, state, attempts, next_attempt_at)
		SELECT e.event_id, d.token, e.recipient_user_id, 2, 'pending', 0, now() - interval '1 minute'
		FROM events e JOIN devices d ON d.user_id = e.recipient_user_id
		WHERE e.event_id LIKE 'evt_p_%'`)

	// The claim's own deadline.
	claim, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	claimed, err := repository.Claim(claim, 16)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 16 {
		t.Fatalf("claimed = %d rows, want 16", len(claimed))
	}
}

// A record writes the state, the status and the next attempt it was given.
func TestARecordWritesTheStateTheStatusAndTheNextAttempt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))
	if _, err := repository.Claim(ctx, 10); err != nil {
		t.Fatalf("Claim: %v", err)
	}

	// The next attempt is pinned, so the assertion does not depend on the
	// clock's precision.
	at := time.Date(2026, 5, 23, 18, 53, 49, 0, time.UTC)
	wrote, err := repository.Record(ctx, "evt_1", "tok_a", store.DeliveryDelivered, at, store.Status(202))
	if err != nil {
		t.Fatalf("Record: %v", err)
	}
	if !wrote {
		t.Fatal("Record wrote nothing, want the outcome written")
	}

	row := readDelivery(t, db, "evt_1", "tok_a")
	if row.state != string(store.DeliveryDelivered) {
		t.Errorf("state = %q, want %q", row.state, store.DeliveryDelivered)
	}
	if !row.lastStatus.Valid || row.lastStatus.Int64 != 202 {
		t.Errorf("last_status = %v, want 202", row.lastStatus)
	}
	if !row.nextAttemptAt.Equal(at) {
		t.Errorf("next attempt = %s, want %s", row.nextAttemptAt, at)
	}
}

// A record does not write a row that already moved on.
func TestARecordDoesNotWriteARowThatMovedOn(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))
	setState(t, db, "evt_1", "tok_a", string(store.DeliveryCancelled))

	wrote, err := repository.Record(ctx, "evt_1", "tok_a", store.DeliveryDelivered, time.Now(), store.Status(202))
	if err != nil {
		t.Fatalf("Record: %v", err)
	}
	if wrote {
		t.Error("Record wrote a row that had already moved on")
	}

	row := readDelivery(t, db, "evt_1", "tok_a")
	if row.state != string(store.DeliveryCancelled) {
		t.Errorf("state = %q, want it unchanged", row.state)
	}
}

// A confirmation lands on a row that is still sending: the outcome write
// has not arrived yet, and the guard matches the row anyway.
func TestAConfirmationLandsOnARowThatIsSending(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))
	setState(t, db, "evt_1", "tok_a", string(store.DeliverySending))

	at := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	wrote, err := repository.Confirm(ctx, "evt_1", "tok_a", at)
	if err != nil {
		t.Fatalf("Confirm: %v", err)
	}
	if !wrote {
		t.Fatal("Confirm wrote nothing, want the confirmation written")
	}

	row := readDelivery(t, db, "evt_1", "tok_a")
	if !row.deliveredAt.Valid || !row.deliveredAt.Time.Equal(at) {
		t.Errorf("delivered_at = %v, want %v", row.deliveredAt, at)
	}
}

// A confirmation moves the row's clock: it is the last write to the row.
func TestAConfirmationMovesTheRowsClock(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))
	setState(t, db, "evt_1", "tok_a", string(store.DeliverySending))
	// The clock is pinned, so the assertion does not depend on the clock's
	// precision.
	pinned := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	setUpdatedAt(t, db, "evt_1", "tok_a", pinned)

	wrote, err := repository.Confirm(ctx, "evt_1", "tok_a", time.Now())
	if err != nil {
		t.Fatalf("Confirm: %v", err)
	}
	if !wrote {
		t.Fatal("Confirm wrote nothing, want the confirmation written")
	}

	row := readDelivery(t, db, "evt_1", "tok_a")
	if !row.updatedAt.After(pinned) {
		t.Errorf("updated_at = %s, want it moved past %s", row.updatedAt, pinned)
	}
}

// A confirmation for a pair we pushed that is waiting for its next attempt
// ends the row, and the pair is not claimed again: the provider took that
// push.
func TestAConfirmationEndsARowWaitingForItsNextAttempt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))
	if _, err := repository.Claim(ctx, 10); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	setState(t, db, "evt_1", "tok_a", string(store.DeliveryPending))

	wrote, err := repository.Confirm(ctx, "evt_1", "tok_a", time.Now())
	if err != nil {
		t.Fatalf("Confirm: %v", err)
	}
	if !wrote {
		t.Fatal("Confirm wrote nothing, want the confirmation written")
	}

	row := readDelivery(t, db, "evt_1", "tok_a")
	if row.state != string(store.DeliveryDelivered) {
		t.Errorf("state = %q, want %q", row.state, store.DeliveryDelivered)
	}

	claimed, err := repository.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 0 {
		t.Fatalf("claimed = %d rows, want none: the pair is delivered", len(claimed))
	}
}

// The outcome write of a timed-out attempt does not un-deliver a pair the
// provider confirmed.
func TestTheOutcomeWriteLeavesAConfirmedPairDelivered(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))
	if _, err := repository.Claim(ctx, 10); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if _, err := repository.Confirm(ctx, "evt_1", "tok_a", time.Now()); err != nil {
		t.Fatalf("Confirm: %v", err)
	}

	wrote, err := repository.Record(ctx, "evt_1", "tok_a", store.DeliveryPending, time.Now(), store.Status(0))
	if err != nil {
		t.Fatalf("Record: %v", err)
	}
	if !wrote {
		t.Fatal("Record wrote nothing, want the outcome written")
	}

	row := readDelivery(t, db, "evt_1", "tok_a")
	if row.state != string(store.DeliveryDelivered) {
		t.Errorf("state = %q, want %q", row.state, store.DeliveryDelivered)
	}
}

// The claim is what counts the attempt, so a row left sending is not back at
// zero.
func TestTheAttemptCountIsChargedByTheClaim(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))

	if _, err := repository.Claim(ctx, 10); err != nil {
		t.Fatalf("first Claim: %v", err)
	}
	// The row is sending, so the second claim does not take it. The attempt
	// it was charged stays charged.
	if _, err := repository.Claim(ctx, 10); err != nil {
		t.Fatalf("second Claim: %v", err)
	}

	row := readDelivery(t, db, "evt_1", "tok_a")
	if row.attempts != 1 {
		t.Errorf("attempts = %d, want 1", row.attempts)
	}
}

// A row that ends failed keeps its attempt count and its last status.
func TestAFailedRowKeepsItsAttemptCountAndStatus(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))
	if _, err := repository.Claim(ctx, 10); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if _, err := repository.Record(ctx, "evt_1", "tok_a", store.DeliveryFailed, time.Now(), store.Status(400)); err != nil {
		t.Fatalf("Record: %v", err)
	}

	row := readDelivery(t, db, "evt_1", "tok_a")
	if row.state != string(store.DeliveryFailed) {
		t.Errorf("state = %q, want %q", row.state, store.DeliveryFailed)
	}
	if row.attempts != 1 {
		t.Errorf("attempts = %d, want 1", row.attempts)
	}
	if !row.lastStatus.Valid || row.lastStatus.Int64 != 400 {
		t.Errorf("last_status = %v, want 400", row.lastStatus)
	}
}

// A 410 takes the device out of service.
func TestA410RemovesTheDevice(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))

	if err := repository.ExpireDevice(ctx, "evt_1", "tok_a"); err != nil {
		t.Fatalf("ExpireDevice: %v", err)
	}

	var state string
	if err := db.QueryRowContext(ctx, `SELECT state FROM devices WHERE token = $1`, "tok_a").Scan(&state); err != nil {
		t.Fatalf("reading the device: %v", err)
	}
	if state != string(store.DeviceRemoved) {
		t.Errorf("device state = %q, want %q", state, store.DeviceRemoved)
	}
}

// A 410 ends every delivery the token still holds.
func TestA410EndsEveryDeliveryTheTokenHolds(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))
	accept(t, repository, event("evt_2", "user_1"))

	if err := repository.ExpireDevice(ctx, "evt_1", "tok_a"); err != nil {
		t.Fatalf("ExpireDevice: %v", err)
	}

	for _, eventID := range []string{"evt_1", "evt_2"} {
		row := readDelivery(t, db, eventID, "tok_a")
		if row.state != string(store.DeliveryExpired) {
			t.Errorf("%s state = %q, want %q", eventID, row.state, store.DeliveryExpired)
		}
	}
}

// An expiry that fails is whole: the device stays in service and its
// deliveries stay pending.
func TestAnExpiryThatFailsIsWhole(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))

	// The constraint makes the device update fail, so the expiry stops at the
	// end and the transaction has to roll the expired deliveries back.
	if _, err := db.ExecContext(ctx,
		`ALTER TABLE devices ADD CONSTRAINT no_removed CHECK (state <> 'removed')`); err != nil {
		t.Fatalf("adding the constraint: %v", err)
	}

	if err := repository.ExpireDevice(ctx, "evt_1", "tok_a"); err == nil {
		t.Fatal("ExpireDevice returned no error, want the constraint's")
	}

	var state string
	if err := db.QueryRowContext(ctx, `SELECT state FROM devices WHERE token = $1`, "tok_a").Scan(&state); err != nil {
		t.Fatalf("reading the device back: %v", err)
	}
	if state != string(store.DeviceActive) {
		t.Errorf("device state = %q, want %q", state, store.DeviceActive)
	}
	if row := readDelivery(t, db, "evt_1", "tok_a"); row.state != string(store.DeliveryPending) {
		t.Errorf("state = %q, want %q", row.state, store.DeliveryPending)
	}
}

// The attempt that got the 410 keeps the status the provider answered with.
func TestTheAttemptThatGotThe410RecordsTheStatus(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))
	if _, err := repository.Claim(ctx, 10); err != nil {
		t.Fatalf("Claim: %v", err)
	}

	if err := repository.ExpireDevice(ctx, "evt_1", "tok_a"); err != nil {
		t.Fatalf("ExpireDevice: %v", err)
	}

	row := readDelivery(t, db, "evt_1", "tok_a")
	if !row.lastStatus.Valid || row.lastStatus.Int64 != 410 {
		t.Errorf("last_status = %v, want 410", row.lastStatus)
	}
}

// A device the provider killed is out of the next event's target set.
func TestADeviceRemovedByA410IsNotInTheNextTargetSet(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))
	if err := repository.ExpireDevice(ctx, "evt_1", "tok_a"); err != nil {
		t.Fatalf("ExpireDevice: %v", err)
	}
	accept(t, repository, event("evt_2", "user_1"))

	rows := deliveryRows(t, db, "evt_2")
	if len(rows) != 0 {
		t.Errorf("the next event's deliveries = %+v, want none", rows)
	}
}

// A 410 for a device an operator already removed is not an error.
func TestA410ForAnAlreadyRemovedDeviceIsNotAnError(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	if err := repository.RemoveDevice(ctx, "tok_a"); err != nil {
		t.Fatalf("RemoveDevice: %v", err)
	}
	accept(t, repository, event("evt_1", "user_1"))

	if err := repository.ExpireDevice(ctx, "evt_1", "tok_a"); err != nil {
		t.Fatalf("ExpireDevice: %v", err)
	}
}

// A 410 leaves the event's other deliveries alone: the event is not dropped.
func TestA410LeavesTheOtherDeliveriesOfTheEventPending(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	mustRegister(t, repository, "user_1", "tok_b")
	accept(t, repository, event("evt_1", "user_1"))

	if err := repository.ExpireDevice(ctx, "evt_1", "tok_a"); err != nil {
		t.Fatalf("ExpireDevice: %v", err)
	}

	row := readDelivery(t, db, "evt_1", "tok_b")
	if row.state != string(store.DeliveryPending) {
		t.Errorf("the other delivery's state = %q, want %q", row.state, store.DeliveryPending)
	}

	claimed, err := repository.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 1 || claimed[0].Token != "tok_b" {
		t.Errorf("claimed = %+v, want the other device", claimed)
	}
}

// A 410 leaves a pair that already reached a terminal state alone: the
// provider did not answer that pair, so its status is not its answer.
func TestA410LeavesAPairThatAlreadyDeliveredAlone(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	accept(t, repository, event("evt_1", "user_1"))
	if _, err := repository.Claim(ctx, 10); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if _, err := repository.Record(ctx, "evt_1", "tok_a", store.DeliveryDelivered, time.Now(), store.Status(202)); err != nil {
		t.Fatalf("Record: %v", err)
	}

	if err := repository.ExpireDevice(ctx, "evt_1", "tok_a"); err != nil {
		t.Fatalf("ExpireDevice: %v", err)
	}

	row := readDelivery(t, db, "evt_1", "tok_a")
	if row.state != string(store.DeliveryDelivered) {
		t.Errorf("state = %q, want %q", row.state, store.DeliveryDelivered)
	}
	if !row.lastStatus.Valid || row.lastStatus.Int64 != 202 {
		t.Errorf("last status = %v, want 202", row.lastStatus)
	}
}

// A 410 leaves the operator's removal time alone: the device was already
// gone, and the provider did not take it away.
func TestA410LeavesTheRemovalTimeAlone(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	if err := repository.RemoveDevice(ctx, "tok_a"); err != nil {
		t.Fatalf("RemoveDevice: %v", err)
	}
	var removal time.Time
	if err := db.QueryRowContext(ctx, `SELECT updated_at FROM devices WHERE token = $1`, "tok_a").Scan(&removal); err != nil {
		t.Fatalf("reading the removal time: %v", err)
	}

	accept(t, repository, event("evt_1", "user_1"))
	if err := repository.ExpireDevice(ctx, "evt_1", "tok_a"); err != nil {
		t.Fatalf("ExpireDevice: %v", err)
	}

	var after time.Time
	if err := db.QueryRowContext(ctx, `SELECT updated_at FROM devices WHERE token = $1`, "tok_a").Scan(&after); err != nil {
		t.Fatalf("reading the removal time: %v", err)
	}
	if !after.Equal(removal) {
		t.Errorf("the removal time = %s, want it left at %s", after, removal)
	}
}

// A 410 changes nothing about the event itself.
func TestA410LeavesTheEventRowUnchanged(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := testdb.New(t)
	repository := store.New(db)

	mustRegister(t, repository, "user_1", "tok_a")
	ev := event("evt_1", "user_1")
	accept(t, repository, ev)

	if err := repository.ExpireDevice(ctx, "evt_1", "tok_a"); err != nil {
		t.Fatalf("ExpireDevice: %v", err)
	}

	var title, body, priority string
	if err := db.QueryRowContext(ctx,
		`SELECT title, body, priority FROM events WHERE event_id = $1`, "evt_1").
		Scan(&title, &body, &priority); err != nil {
		t.Fatalf("reading the event: %v", err)
	}
	if title != ev.Title || body != ev.Body || priority != ev.Priority {
		t.Errorf("the event = %q, %q, %q, want it unchanged", title, body, priority)
	}
}

// deliveryRow is one row of the deliveries table, as the test reads it.
type deliveryRow struct {
	eventID   string
	token     string
	recipient string
	position  int64
}

// deliveryRows returns the delivery rows of an event, in token order. The
// query is written here rather than called, so the store carries no reader
// with no caller.
func deliveryRows(t *testing.T, db *sql.DB, eventID string) []deliveryRow {
	t.Helper()
	rows, err := db.QueryContext(t.Context(),
		`SELECT event_id, token, recipient_user_id, position FROM deliveries WHERE event_id = $1 ORDER BY token`,
		eventID)
	if err != nil {
		t.Fatalf("reading the deliveries: %v", err)
	}
	defer rows.Close()

	var found []deliveryRow
	for rows.Next() {
		var row deliveryRow
		if err := rows.Scan(&row.eventID, &row.token, &row.recipient, &row.position); err != nil {
			t.Fatalf("scanning the deliveries: %v", err)
		}
		found = append(found, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading the deliveries: %v", err)
	}
	return found
}

// accept stores an event, so the deliveries exist.
func accept(t *testing.T, repository *store.Store, ev store.Event) {
	t.Helper()
	if _, err := repository.AcceptEvent(t.Context(), ev); err != nil {
		t.Fatalf("AcceptEvent: %v", err)
	}
}

// deliveryState is one delivery row, as the test reads it.
type deliveryState struct {
	state         string
	attempts      int
	lastStatus    sql.NullInt64
	nextAttemptAt time.Time
	deliveredAt   sql.NullTime
	updatedAt     time.Time
}

func readDelivery(t *testing.T, db *sql.DB, eventID, token string) deliveryState {
	t.Helper()
	var row deliveryState
	err := db.QueryRowContext(t.Context(),
		`SELECT state, attempts, last_status, next_attempt_at, delivered_at, updated_at
		 FROM deliveries WHERE event_id = $1 AND token = $2`,
		eventID, token).Scan(&row.state, &row.attempts, &row.lastStatus, &row.nextAttemptAt,
		&row.deliveredAt, &row.updatedAt)
	if err != nil {
		t.Fatalf("reading the delivery: %v", err)
	}
	return row
}

// setState puts a delivery in a state, so the gate is tested without the path
// that reaches it.
func setState(t *testing.T, db *sql.DB, eventID, token, state string) {
	t.Helper()
	if _, err := db.ExecContext(t.Context(),
		`UPDATE deliveries SET state = $3 WHERE event_id = $1 AND token = $2`,
		eventID, token, state); err != nil {
		t.Fatalf("setting the delivery state: %v", err)
	}
}

// setUpdatedAt pins a delivery's clock, so a second write is visible.
func setUpdatedAt(t *testing.T, db *sql.DB, eventID, token string, when time.Time) {
	t.Helper()
	if _, err := db.ExecContext(t.Context(),
		`UPDATE deliveries SET updated_at = $3 WHERE event_id = $1 AND token = $2`,
		eventID, token, when); err != nil {
		t.Fatalf("pinning the delivery clock: %v", err)
	}
}

// setNextAttempt puts a delivery's next attempt in the future.
func setNextAttempt(t *testing.T, db *sql.DB, eventID, token string, when time.Time) {
	t.Helper()
	if _, err := db.ExecContext(t.Context(),
		`UPDATE deliveries SET next_attempt_at = $3 WHERE event_id = $1 AND token = $2`,
		eventID, token, when); err != nil {
		t.Fatalf("setting the next attempt: %v", err)
	}
}

// pinCreatedAt moves an event's arrival.
func pinCreatedAt(t *testing.T, db *sql.DB, eventID string, when time.Time) {
	t.Helper()
	if _, err := db.ExecContext(t.Context(),
		`UPDATE events SET created_at = $2 WHERE event_id = $1`, eventID, when); err != nil {
		t.Fatalf("pinning the arrival: %v", err)
	}
}
