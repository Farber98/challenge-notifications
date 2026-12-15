// Package delivery dispatches the accepted events to the devices.
//
// The store holds the work: a delivery row is one event aimed at one device,
// and the row's state says where it is. This package claims the rows a
// worker may send, pushes them, and records what the gateway answered.
package delivery

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/Farber98/challenge-notifications/internal/gateway"
	"github.com/Farber98/challenge-notifications/internal/observability"
	"github.com/Farber98/challenge-notifications/internal/store"
)

// Store is what the delivery package needs from the durable state.
type Store interface {
	Claim(ctx context.Context, limit int) ([]store.ClaimedDelivery, error)
	Record(ctx context.Context, eventID, token string, state store.DeliveryState, nextAttemptAt time.Time, lastStatus *int) (bool, error)
	ExpireDevice(ctx context.Context, eventID, token string) error
	ListSending(ctx context.Context) ([]store.SendingDelivery, error)
	Confirm(ctx context.Context, eventID, token string, deliveredAt time.Time) (bool, error)
}

// Gateway is the push gateway, as far as this package is concerned.
type Gateway interface {
	Push(ctx context.Context, p gateway.Push) (gateway.Result, error)
	Attempts(ctx context.Context) ([]gateway.Attempt, error)
}

// Confirmation is the gateway's delivery confirmation for one pair.
type Confirmation struct {
	EventID     string
	Token       string
	DeliveredAt time.Time
	Status      string
}

// Metrics counts the pushes, the retries, the latency and the wait.
type Metrics interface {
	Push(outcome observability.PushOutcome, d time.Duration)
	Retry(reason observability.RetryReason)
	InFlight(delta int)
	Latency(d time.Duration)
	Wait(d time.Duration)
}

// StatusDelivered is the status the provider writes when the phone rang.
const StatusDelivered = "delivered"

const (
	// pollInterval is how long we wait before we touch the database again:
	// a worker looking for work, or a write that did not land. An empty
	// claim costs a fraction of a millisecond.
	pollInterval = 100 * time.Millisecond
	// retryBudget is how many attempts a delivery gets before it fails.
	retryBudget = 10
	// firstBackoff is the delay before the second attempt. It doubles and
	// stops at maxBackoff.
	firstBackoff = 200 * time.Millisecond
	// maxBackoff is the longest a retry waits.
	maxBackoff = 5 * time.Second
	// claimTimeout is how long one claim may take. It is far above what a
	// claim costs, so it bounds a stalled database and not a busy one, and a
	// claim that runs out gives its connection back.
	claimTimeout = 2 * time.Second
	// writeTimeout is how long one attempt to write gets. A write that hangs
	// gives its connection back, and the write is tried again.
	writeTimeout = 10 * time.Second
	// confirmAttempts is how many times the confirmation write is tried: the
	// provider sends the callback once, so a failure here loses the evidence
	// for good. Three covers a transient failure; an outage is not waited out,
	// because the request would hold for the whole budget.
	confirmAttempts = 3
)

// Service dispatches the deliveries.
type Service struct {
	store   Store
	gateway Gateway
	metrics Metrics
	workers int
	batch   int
	log     *slog.Logger
}

// New builds the service. The worker count is how many deliveries are in
// flight at once, and the batch is how many rows a worker takes at a time.
func New(s Store, g Gateway, metrics Metrics, workers, batch int, log *slog.Logger) *Service {
	return &Service{store: s, gateway: g, metrics: metrics, workers: workers, batch: batch, log: log}
}

// Run starts the workers and waits for them.
func (s *Service) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for range s.workers {
		wg.Go(func() { s.work(ctx) })
	}
	wg.Wait()
}

// Open returns the deliveries a crash left open: the rows a worker claimed
// and never finished. It is read before the workers start, so a row a live
// worker holds is never taken for one.
func (s *Service) Open(ctx context.Context) ([]store.SendingDelivery, error) {
	return s.store.ListSending(ctx)
}

// Recover settles the rows a crash left open against the provider's log. It
// waits out the provider's in-flight window before it asks, so a push the
// provider took and has not written down is not sent again, and it retries
// while the log is unreachable.
func (s *Service) Recover(ctx context.Context, open []store.SendingDelivery, settle time.Duration) error {
	if len(open) == 0 {
		return nil
	}
	sleep(ctx, settle)
	for {
		attempts, err := s.gateway.Attempts(ctx)
		if err != nil {
			s.log.Warn("reading the provider ledger", "error", err)
			sleep(ctx, pollInterval)
			if ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}
		accepted := make(map[store.Pair]bool, len(attempts))
		for _, a := range attempts {
			if a.Status == http.StatusAccepted {
				accepted[store.Pair{EventID: a.EventID, Token: a.Token}] = true
			}
		}
		resumed, delivered, failed := 0, 0, 0
		for _, row := range open {
			state := store.DeliveryPending
			// The row keeps the status it came with, unless the provider took it.
			status := row.LastStatus
			switch {
			case accepted[store.Pair{EventID: row.EventID, Token: row.Token}]:
				state = store.DeliveryDelivered
				status = store.Status(http.StatusAccepted)
				delivered++
			case row.Attempts >= retryBudget:
				state = store.DeliveryFailed
				failed++
				// The notification is lost: nothing picks a failed row up again.
				s.log.Error("a delivery ran out of attempts",
					"event_id", row.EventID, "token", row.Token)
			default:
				resumed++
			}
			s.record(ctx, row.EventID, row.Token, state, time.Now(), status)
		}
		s.log.InfoContext(ctx, "resolving the deliveries a crash left open",
			"rows", len(open), "resumed", resumed, "delivered", delivered,
			"failed", failed)
		return nil
	}
}

// Confirm records the gateway's delivery confirmation for one pair. It
// reports whether it wrote a row.
//
// A confirmation that is not a delivery writes nothing: a timestamp named
// delivered_at on a delivery that did not happen is a lie.
//
// The write outlives the request that carried it: the provider sends the
// callback once and nothing retries it, so a write that dies with the request
// loses the evidence for good. It outlives a failure too: the write is tried
// again inside its budget, because a lost confirmation is a pair pushed twice.
func (s *Service) Confirm(ctx context.Context, c Confirmation) (bool, error) {
	if c.Status != StatusDelivered {
		return false, nil
	}
	// The budget is the one the single attempt had, so the handler waits no
	// longer than it did. Each attempt takes what is left of it, so a write
	// that waits for a connection is not cut short.
	deadline := time.Now().Add(writeTimeout)
	var err error
	for attempt := 1; attempt <= confirmAttempts; attempt++ {
		write, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
		var wrote bool
		wrote, err = s.store.Confirm(write, c.EventID, c.Token, c.DeliveredAt)
		cancel()
		if err == nil {
			s.log.InfoContext(ctx, "delivery confirmation",
				"event_id", c.EventID, "token", c.Token, "wrote", wrote)
			return wrote, nil
		}
		if attempt == confirmAttempts || time.Now().After(deadline) {
			break
		}
		// The wait cannot carry the handler past the budget.
		wait := backoff(attempt)
		if remaining := time.Until(deadline); wait > remaining {
			wait = remaining
		}
		sleep(context.WithoutCancel(ctx), wait)
	}
	return false, err
}

// work is one worker's loop: claim the rows that may go out, push them, and
// record what came back.
func (s *Service) work(ctx context.Context) {
	for ctx.Err() == nil {
		claim, cancel := context.WithTimeout(ctx, claimTimeout)
		claimed, err := s.store.Claim(claim, s.batch)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			s.log.Warn("claiming deliveries", "error", err)
			sleep(ctx, pollInterval)
			continue
		}
		if len(claimed) == 0 {
			sleep(ctx, pollInterval)
			continue
		}
		var wg sync.WaitGroup
		for _, w := range claimed {
			if w.Attempts == 1 {
				// The wait: how long the pair sat in the queue before a
				// worker took it. A pair counts once, at its first attempt:
				// the wait of a later attempt is the backoff, not the queue.
				s.metrics.Wait(w.Age)
			}
			wg.Go(func() { s.dispatch(ctx, w) })
		}
		wg.Wait()
	}
}

// dispatch pushes one claimed delivery and records the outcome.
func (s *Service) dispatch(ctx context.Context, w store.ClaimedDelivery) {
	// The push outlives the worker's cancellation: a push already at the
	// gateway finishes and records its outcome. The timeout bounds it.
	pushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), gateway.Timeout)
	defer cancel()

	// The provider's window runs from the push, so the clock starts here.
	started := time.Now()
	s.metrics.InFlight(1)
	res, err := s.gateway.Push(pushCtx, gateway.Push{
		DeviceToken: w.Token,
		Platform:    w.Platform,
		EventID:     w.EventID,
		Title:       w.Title,
		Body:        w.Body,
		Priority:    w.Priority,
	})
	s.metrics.InFlight(-1)
	answered := time.Since(started)

	// The outcome outlives the worker: a push that was in flight when the
	// worker stopped still has to write its row, and the write is retried
	// until it lands.
	outcome := context.WithoutCancel(ctx)

	if err == nil && res.Status == http.StatusGone {
		// A 410 is a device transition, not a row outcome: the token is
		// dead for every delivery it holds.
		s.metrics.Push(observability.PushExpired, answered)
		s.expire(outcome, w)
		return
	}
	state, at, pushOutcome := s.classify(w, res, err, started)
	s.metrics.Push(pushOutcome, answered)
	if pushOutcome == observability.PushDelivered {
		// Only a pair the provider took gets a latency: the ones it did not
		// take are counted by the push counter. The age and the answer come
		// from two clocks, so the age is the database's own difference and
		// the answer is the time the provider took.
		s.metrics.Latency(w.Age + answered)
	}
	s.record(outcome, w.EventID, w.Token, state, at, new(res.Status))
}

// classify turns one gateway answer into the row's next state, the time it
// may be claimed again and the outcome the push counter carries.
func (s *Service) classify(w store.ClaimedDelivery, res gateway.Result, err error, started time.Time) (store.DeliveryState, time.Time, observability.PushOutcome) {
	switch {
	case err != nil:
		// No answer means the provider may have taken the push, so the pair
		// waits out the provider's window. A broken connection is not a push
		// that never left: reading it as one delivers the pair twice.
		state, at := s.retry(w, observability.RetryUnknown, res.Status, started.Add(gateway.Window))
		return state, at, observability.PushUnknown
	case res.Status == http.StatusAccepted:
		return store.DeliveryDelivered, time.Now(), observability.PushDelivered
	case res.Status == http.StatusTooManyRequests:
		// The gateway's own delay wins: a rate limit comes with the
		// answer, and our backoff is a guess about a gateway that is
		// merely failing.
		delay := res.RetryAfter
		if delay <= 0 {
			delay = backoff(w.Attempts)
		}
		// A rate-limited push waits for the gateway and not for the
		// budget, so its retry is counted here.
		s.metrics.Retry(observability.RetryRateLimited)
		return store.DeliveryPending, time.Now().Add(delay), observability.PushRateLimited
	case res.Status == http.StatusBadRequest:
		// A 400 is about the request, so sending it again gets the same
		// answer. It is our fault, not the gateway's.
		s.log.Error("the gateway refused the request",
			"event_id", w.EventID, "token", w.Token, "status", res.Status)
		return store.DeliveryFailed, time.Now(), observability.PushRejected
	default:
		// A 5xx, or a status no requirement names, is a retry, and the
		// budget bounds it.
		state, at := s.retry(w, observability.RetryServerError, res.Status, time.Now().Add(backoff(w.Attempts)))
		return state, at, observability.PushServerError
	}
}

// retry schedules the next attempt for a given time, or fails the delivery
// when the budget is spent.
func (s *Service) retry(w store.ClaimedDelivery, reason observability.RetryReason, status int, at time.Time) (store.DeliveryState, time.Time) {
	if w.Attempts >= retryBudget {
		// The notification is lost: nothing picks a failed row up again.
		s.log.Error("a delivery ran out of attempts",
			"event_id", w.EventID, "token", w.Token, "status", status)
		return store.DeliveryFailed, time.Now()
	}
	// The attempt is counted when it is scheduled: a delivery that ran out
	// of attempts is never tried again.
	s.metrics.Retry(reason)
	return store.DeliveryPending, at
}

// record writes the outcome of one delivery, and retries until it is written
// or the context ends. A row left in sending blocks every later event for its
// recipient, so a failed write is not something to walk away from. Each
// attempt has a deadline of its own, so a write that hangs gives its
// connection back and the next attempt tries again. The interval between
// attempts is the same backoff a retry gets, so a store that is down is asked
// less often the longer it is down.
func (s *Service) record(ctx context.Context, eventID, token string, state store.DeliveryState, at time.Time, status *int) {
	for attempt := 1; ; attempt++ {
		write, cancel := context.WithTimeout(ctx, writeTimeout)
		wrote, err := s.store.Record(write, eventID, token, state, at, status)
		cancel()
		if err == nil {
			if !wrote {
				s.log.Warn("a delivery moved on before its outcome was recorded",
					"event_id", eventID, "token", token)
			}
			return
		}
		s.log.Warn("recording a delivery outcome", "error", err,
			"event_id", eventID, "token", token)
		sleep(ctx, backoff(attempt))
		if ctx.Err() != nil {
			return
		}
	}
}

// expire takes the token out of service and ends the deliveries it holds.
func (s *Service) expire(ctx context.Context, w store.ClaimedDelivery) {
	for {
		write, cancel := context.WithTimeout(ctx, writeTimeout)
		err := s.store.ExpireDevice(write, w.EventID, w.Token)
		cancel()
		if err == nil {
			return
		}
		s.log.Warn("expiring a device", "error", err,
			"event_id", w.EventID, "token", w.Token)
		sleep(ctx, pollInterval)
		if ctx.Err() != nil {
			return
		}
	}
}

// backoff is the delay before the next attempt, given how many attempts have
// already been made. It doubles with each attempt and stops at the cap.
func backoff(attempts int) time.Duration {
	delay := firstBackoff
	for i := 1; i < attempts; i++ {
		delay *= 2
		if delay >= maxBackoff {
			return maxBackoff
		}
	}
	return delay
}

// sleep waits, unless the context ends first.
func sleep(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
