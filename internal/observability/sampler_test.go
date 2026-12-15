package observability_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Farber98/challenge-notifications/internal/observability"
)

// fakeQueueStore answers with a fixed number of open rows and a fixed age.
type fakeQueueStore struct {
	open   int
	oldest time.Duration
	err    error
	ageErr error
	called chan struct{}
}

func (f *fakeQueueStore) CountOpenDeliveries(ctx context.Context) (int, error) {
	if f.called != nil {
		select {
		case f.called <- struct{}{}:
		default:
		}
	}
	if f.err != nil {
		return 0, f.err
	}
	return f.open, nil
}

func (f *fakeQueueStore) OldestOpenDeliveryAge(ctx context.Context) (time.Duration, error) {
	if f.ageErr != nil {
		return 0, f.ageErr
	}
	if f.err != nil {
		return 0, f.err
	}
	return f.oldest, nil
}

// The sampler reads the open rows and sets the gauge.
func TestTheSamplerSetsTheDepthGauge(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m := observability.New(nil, nil, quietLogger())
		store := &fakeQueueStore{open: 3, called: make(chan struct{}, 1)}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		// The interval is longer than the test, so only the first read can set
		// the gauge.
		go m.SampleQueue(ctx, store, time.Hour)

		waitForRead(t, store)
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if value(t, exposition(t, m), "delivery_queue_depth") == 3 {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatal("the depth was not read")
	})
}

// The sampler sets the gauge of the oldest row.
func TestTheSamplerSetsTheOldestGauge(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m := observability.New(nil, nil, quietLogger())
		store := &fakeQueueStore{open: 3, oldest: 90 * time.Second, called: make(chan struct{}, 1)}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		// The interval is longer than the test, so only the first read can set
		// the gauge.
		go m.SampleQueue(ctx, store, time.Hour)

		waitForRead(t, store)
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if value(t, exposition(t, m), "delivery_oldest_open_seconds") == 90 {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatal("the oldest age was not read")
	})
}

// A failed age read keeps the last value.
func TestTheOldestKeepsItsValueWhenTheReadFails(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m := observability.New(nil, nil, quietLogger())
		m.Oldest(90 * time.Second)
		store := &fakeQueueStore{open: 3, ageErr: errors.New("the database is down"), called: make(chan struct{}, 1)}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go m.SampleQueue(ctx, store, 10*time.Millisecond)

		waitForRead(t, store)
		// The read that would change the gauge failed, so it keeps its value.
		deadline := time.Now().Add(200 * time.Millisecond)
		for time.Now().Before(deadline) {
			if got := value(t, exposition(t, m), "delivery_oldest_open_seconds"); got != 90 {
				t.Fatalf("the gauge = %v, want the last value it carried", got)
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
}

// A read that fails keeps the last value, and the rest of the metrics are
// unaffected.
func TestTheDepthKeepsItsValueWhenTheReadFails(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m := observability.New(nil, nil, quietLogger())
		m.Depth(5)
		store := &fakeQueueStore{err: errors.New("the database is down"), called: make(chan struct{}, 1)}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go m.SampleQueue(ctx, store, 10*time.Millisecond)

		waitForRead(t, store)
		if got := value(t, exposition(t, m), "delivery_queue_depth"); got != 5 {
			t.Errorf("the gauge = %v, want the last value it carried", got)
		}
	})
}

// A read that was cancelled on purpose is not a failure, so it is not
// logged as one.
func TestACancelledReadIsNotLoggedAsAFailure(t *testing.T) {
	t.Parallel()
	var lines bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&lines, nil))
	store := &fakeQueueStore{err: errors.New("the database is down"), called: make(chan struct{}, 1)}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	synctest.Test(t, func(t *testing.T) {
		m := observability.New(nil, nil, logger)
		go m.SampleQueue(ctx, store, time.Hour)

		waitForRead(t, store)
		// The sampler is done with its first read and gone, so the log it
		// would have written is written.
		synctest.Wait()

		if lines.Len() != 0 {
			t.Errorf("the log = %s, want no line: the read was cancelled on purpose", lines.String())
		}
	})
}

// The sampler stops when the context ends.
func TestTheSamplerStopsWhenTheContextEnds(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m := observability.New(nil, nil, quietLogger())
		store := &fakeQueueStore{open: 3, called: make(chan struct{}, 1)}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan struct{})
		go func() {
			m.SampleQueue(ctx, store, time.Millisecond)
			close(done)
		}()

		waitForRead(t, store)
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("the sampler did not stop when the context ended")
		}
	})
}

// waitForRead waits for the sampler's first read.
func waitForRead(t *testing.T, store *fakeQueueStore) {
	t.Helper()
	select {
	case <-store.called:
	case <-time.After(2 * time.Second):
		t.Fatal("the sampler did not read")
	}
}
