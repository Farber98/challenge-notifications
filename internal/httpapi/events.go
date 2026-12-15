package httpapi

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/Farber98/challenge-notifications/internal/store"
)

// eventTrace is the answer to GET /events/{event_id}: the event, and what
// happened to each push it was aimed at.
type eventTrace struct {
	EventID         string          `json:"event_id"`
	RecipientUserID string          `json:"recipient_user_id"`
	Title           string          `json:"title"`
	Body            string          `json:"body"`
	Priority        string          `json:"priority"`
	OccurredAt      string          `json:"occurred_at"`
	AcceptedAt      time.Time       `json:"accepted_at"`
	Deliveries      []deliveryTrace `json:"deliveries"`
}

// deliveryTrace is what happened to one push.
//
// The device token is in the answer because it is the only identifier a
// device has here, and "the third device failed" is not an answer an operator
// can act on.
type deliveryTrace struct {
	DeviceToken string     `json:"device_token"`
	State       string     `json:"state"`
	Attempts    int        `json:"attempts"`
	LastStatus  *int       `json:"last_status"`
	DeliveredAt *time.Time `json:"delivered_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
}

// traceEvent answers what happened to one event.
func (s *Server) traceEvent(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), dbTimeout)
	defer cancel()

	eventID := r.PathValue("event_id")
	nameEvent(r.Context(), eventID)
	trace, err := s.traces.Trace(ctx, eventID)
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "event_not_found", "no such event")
		return
	case err != nil:
		s.log.ErrorContext(r.Context(), "tracing an event", "error", err,
			"event_id", eventID)
		writeError(w, http.StatusInternalServerError, "internal_error", "could not read the event")
		return
	}

	deliveries := make([]deliveryTrace, 0, len(trace.Deliveries))
	for _, d := range trace.Deliveries {
		entry := deliveryTrace{
			DeviceToken: d.Token,
			State:       string(d.State),
			Attempts:    d.Attempts,
			LastStatus:  d.LastStatus,
			UpdatedAt:   d.UpdatedAt.UTC(),
		}
		if d.DeliveredAt != nil {
			moment := d.DeliveredAt.UTC()
			entry.DeliveredAt = &moment
		}
		deliveries = append(deliveries, entry)
	}

	writeJSON(w, http.StatusOK, eventTrace{
		EventID:         trace.EventID,
		RecipientUserID: trace.RecipientUserID,
		Title:           trace.Title,
		Body:            trace.Body,
		Priority:        trace.Priority,
		OccurredAt:      trace.OccurredAt,
		AcceptedAt:      trace.AcceptedAt.UTC(),
		Deliveries:      deliveries,
	})
}
