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
	"github.com/Farber98/challenge-notifications/internal/store"
)

// Store is what the delivery package needs from the durable state.
type Store interface {
	Claim(ctx context.Context, limit int) ([]store.ClaimedDelivery, error)
	Record(ctx context.Context, eventID, token string, state store.DeliveryState, nextAttemptAt time.Time, lastStatus int) (bool, error)
	ExpireDevice(ctx context.Context, eventID, token string) error
}

// Gateway is the push gateway, as far as this package is concerned.
type Gateway interface {
	Push(ctx context.Context, p gateway.Push) (gateway.Result, error)
}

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
	// recordTimeout is how long the outcome write gets. The push may have
	// spent the whole push budget, and the row still has to land.
	recordTimeout = 10 * time.Second
)

// Service dispatches the deliveries.
type Service struct {
	store   Store
	gateway Gateway
	workers int
	batch   int
	log     *slog.Logger
}

// New builds the service. The worker count is how many deliveries are in
// flight at once, and the batch is how many rows a worker takes at a time.
func New(s Store, g Gateway, workers, batch int, log *slog.Logger) *Service {
	return &Service{store: s, gateway: g, workers: workers, batch: batch, log: log}
}

// Run starts the workers and waits for them.
func (s *Service) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for range s.workers {
		wg.Go(func() { s.work(ctx) })
	}
	wg.Wait()
}

// work is one worker's loop: claim the rows that may go out, push them, and
// record what came back.
func (s *Service) work(ctx context.Context) {
	for ctx.Err() == nil {
		claimed, err := s.store.Claim(ctx, s.batch)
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

	res, err := s.gateway.Push(pushCtx, gateway.Push{
		DeviceToken: w.Token,
		Platform:    w.Platform,
		EventID:     w.EventID,
		Title:       w.Title,
		Body:        w.Body,
		Priority:    w.Priority,
	})

	// The outcome gets its own budget, and it starts now: the push may
	// have used all of its own, and the row still has to land.
	outcome, cancelOutcome := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancelOutcome()

	if err == nil && res.Status == http.StatusGone {
		// A 410 is a device transition, not a row outcome: the token is
		// dead for every delivery it holds.
		s.expire(outcome, w)
		return
	}
	state, at := s.classify(w, res, err)
	s.record(outcome, w, state, at, res.Status)
}

// classify turns one gateway answer into the row's next state and the time it
// may be claimed again.
func (s *Service) classify(w store.ClaimedDelivery, res gateway.Result, err error) (store.DeliveryState, time.Time) {
	switch {
	case err != nil:
		// No answer arrived: the gateway may or may not have taken it, so
		// it is a retry.
		return s.retry(w, res.Status)
	case res.Status == http.StatusAccepted:
		return store.DeliveryDelivered, time.Now()
	case res.Status == http.StatusTooManyRequests:
		// The gateway's own delay wins: a rate limit comes with the
		// answer, and our backoff is a guess about a gateway that is
		// merely failing.
		delay := res.RetryAfter
		if delay <= 0 {
			delay = backoff(w.Attempts)
		}
		return store.DeliveryPending, time.Now().Add(delay)
	case res.Status == http.StatusBadRequest:
		// A 400 is about the request, so sending it again gets the same
		// answer. It is our fault, not the gateway's.
		s.log.Error("the gateway refused the request",
			"event_id", w.EventID, "token", w.Token, "status", res.Status)
		return store.DeliveryFailed, time.Now()
	default:
		// A 5xx, or a status no requirement names, is a retry, and the
		// budget bounds it.
		return s.retry(w, res.Status)
	}
}

// retry schedules the next attempt, or fails the delivery when the budget is
// spent.
func (s *Service) retry(w store.ClaimedDelivery, status int) (store.DeliveryState, time.Time) {
	if w.Attempts >= retryBudget {
		// The notification is lost: nothing picks a failed row up again.
		s.log.Error("a delivery ran out of attempts",
			"event_id", w.EventID, "token", w.Token, "status", status)
		return store.DeliveryFailed, time.Now()
	}
	return store.DeliveryPending, time.Now().Add(backoff(w.Attempts))
}

// record writes the outcome, and retries until it is written or the context
// ends. A row left in sending blocks its recipient, so a failed write is not
// something to walk away from.
func (s *Service) record(ctx context.Context, w store.ClaimedDelivery, state store.DeliveryState, at time.Time, status int) {
	for {
		wrote, err := s.store.Record(ctx, w.EventID, w.Token, state, at, status)
		if err == nil {
			if !wrote {
				s.log.Warn("a delivery moved on before its outcome was recorded",
					"event_id", w.EventID, "token", w.Token)
			}
			return
		}
		s.log.Warn("recording a delivery outcome", "error", err)
		sleep(ctx, pollInterval)
		if ctx.Err() != nil {
			return
		}
	}
}

// expire takes the token out of service and ends the deliveries it holds.
func (s *Service) expire(ctx context.Context, w store.ClaimedDelivery) {
	for {
		err := s.store.ExpireDevice(ctx, w.EventID, w.Token)
		if err == nil {
			return
		}
		s.log.Warn("expiring a device", "error", err)
		sleep(ctx, pollInterval)
		if ctx.Err() != nil {
			return
		}
	}
}

// backoff is the delay before the next attempt. It doubles with each attempt
// and stops at the cap.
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
