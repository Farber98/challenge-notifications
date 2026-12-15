// Package ingestion owns the acceptance of an event.
//
// It validates what the upstream sent, maps the priority to the lane the
// event waits in, and hands the event to the store. It sends no push.
package ingestion

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/Farber98/challenge-notifications/internal/store"
)

// ErrInvalidRequest means the event could not be accepted.
var ErrInvalidRequest = errors.New("event_id and recipient_user_id are required")

// acceptTimeout bounds the store call, so a database that stalls cannot hold
// the request open.
const acceptTimeout = 2 * time.Second

// Store is the part of the durable state this package needs.
type Store interface {
	AcceptEvent(ctx context.Context, ev store.Event) (store.AcceptResult, error)
}

// Metrics counts the events that reached nobody.
type Metrics interface {
	NoTarget()
}

// Service owns the rules for accepting an event.
type Service struct {
	store   Store
	metrics Metrics
	log     *slog.Logger
}

// New builds the service.
func New(events Store, metrics Metrics, log *slog.Logger) *Service {
	return &Service{store: events, metrics: metrics, log: log}
}

// Accept stores an event and its target set.
func (s *Service) Accept(ctx context.Context, event store.Event) error {
	// Empty is the only rejection: both ids are minted elsewhere, and the
	// recipient has to match the device's owner byte for byte.
	if event.EventID == "" || event.RecipientUserID == "" {
		return ErrInvalidRequest
	}
	event.Priority = s.lane(ctx, event)

	ctx, cancel := context.WithTimeout(ctx, acceptTimeout)
	defer cancel()

	result, err := s.store.AcceptEvent(ctx, event)
	if err != nil {
		return err
	}
	// Nobody holds a device for the recipient: that is a fact about the
	// world, not an error.
	if result.Stored && result.Targets == 0 {
		s.metrics.NoTarget()
		s.log.WarnContext(ctx, "event with no target",
			"event_id", event.EventID,
			"recipient_user_id", event.RecipientUserID)
	}
	return nil
}

// lane maps the incoming priority to the lane the event waits in. A value the
// API names takes its own lane quietly; any other value takes the normal lane
// and is logged, because an event is never lost over a routing hint.
func (s *Service) lane(ctx context.Context, event store.Event) string {
	switch event.Priority {
	case store.PriorityHigh:
		return store.PriorityHigh
	case store.PriorityNormal, "":
		return store.PriorityNormal
	}
	s.log.WarnContext(ctx, "unknown priority",
		"event_id", event.EventID, "priority", event.Priority)
	return store.PriorityNormal
}
