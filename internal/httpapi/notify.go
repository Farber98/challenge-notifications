package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/Farber98/challenge-notifications/internal/ingestion"
	"github.com/Farber98/challenge-notifications/internal/store"
)

// notifyRequest is the body of POST /notify.
type notifyRequest struct {
	EventID         string `json:"event_id"`
	RecipientUserID string `json:"recipient_user_id"`
	Title           string `json:"title"`
	Body            string `json:"body"`
	Priority        string `json:"priority"`
	OccurredAt      string `json:"occurred_at"`
}

// acceptEvent takes an event for delivery.
//
// The answer is 202 with no body: the event is accepted for delivery, and
// the client sent everything we would put in the answer.
func (s *Server) acceptEvent(w http.ResponseWriter, r *http.Request) {
	body, ok := readBody(w, r)
	if !ok {
		return
	}

	var request *notifyRequest
	if err := json.Unmarshal(body, &request); err != nil || request == nil {
		writeError(w, http.StatusBadRequest, "invalid_request",
			"the body must be a JSON object with event_id and recipient_user_id")
		return
	}

	event := store.Event{
		EventID:         request.EventID,
		RecipientUserID: request.RecipientUserID,
		Title:           request.Title,
		Body:            request.Body,
		Priority:        request.Priority,
		OccurredAt:      request.OccurredAt,
	}
	nameEvent(r.Context(), request.EventID)
	if err := s.events.Accept(r.Context(), event); err != nil {
		if errors.Is(err, ingestion.ErrInvalidRequest) {
			writeError(w, http.StatusBadRequest, "invalid_request",
				"event_id and recipient_user_id are required")
			return
		}
		s.log.ErrorContext(r.Context(), "accepting an event", "error", err,
			"event_id", request.EventID)
		writeError(w, http.StatusInternalServerError, "internal_error",
			"could not accept the event")
		return
	}

	w.WriteHeader(http.StatusAccepted)
}
