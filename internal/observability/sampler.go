package observability

import (
	"context"
	"time"
)

// SampleInterval is how often the queue is read.
const SampleInterval = 5 * time.Second

// sampleTimeout bounds one sample, so a statement that hangs gives its
// connection back and the next sample tries again.
const sampleTimeout = 2 * time.Second

// warnInterval is how often a failed read is written to the log. A database
// that stays down would fill the log with the same line otherwise.
const warnInterval = time.Minute

// QueueStore reads the open delivery rows: how many there are, and how long
// the oldest one has waited.
type QueueStore interface {
	CountOpenDeliveries(ctx context.Context) (int, error)
	OldestOpenDeliveryAge(ctx context.Context) (time.Duration, error)
}

// SampleQueue reads the open rows on an interval and sets the gauges until
// the context ends.
func (m *Metrics) SampleQueue(ctx context.Context, store QueueStore, interval time.Duration) {
	var lastWarned time.Time
	warn := func(err error) {
		// A read that was cancelled on purpose is not a failure.
		if ctx.Err() != nil {
			return
		}
		if time.Since(lastWarned) < warnInterval {
			return
		}
		lastWarned = time.Now()
		m.log.WarnContext(ctx, "reading the queue", "error", err)
	}
	sample := func() {
		read, cancel := context.WithTimeout(ctx, sampleTimeout)
		defer cancel()

		n, err := store.CountOpenDeliveries(read)
		if err != nil {
			warn(err)
			return
		}
		m.Depth(n)

		oldest, err := store.OldestOpenDeliveryAge(read)
		if err != nil {
			warn(err)
			return
		}
		m.Oldest(oldest)
	}

	// The first read is at once, so the gauge is true before the first tick.
	sample()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sample()
		}
	}
}
