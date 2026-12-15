package httpapi

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/Farber98/challenge-notifications/internal/delivery"
)

// ConfirmPath is where the gateway sends the delivery confirmation.
const ConfirmPath = "/devices/confirm"

// confirmRequest is the body of POST /devices/confirm.
type confirmRequest struct {
	EventID     string  `json:"event_id"`
	DeviceToken string  `json:"device_token"`
	DeliveredAt float64 `json:"delivered_at"` // seconds since the epoch
	Status      string  `json:"status"`
}

// confirmDelivery records the gateway's confirmation for one pair.
//
// The answer is 202 whatever the confirmation said: the gateway ignores it,
// and an error would change nothing.
func (s *Server) confirmDelivery(w http.ResponseWriter, r *http.Request) {
	body, ok := readBody(w, r)
	if !ok {
		return
	}

	// A body without a pair is not a confirmation. The store would match no
	// row, and the answer would be a 202 that says nothing went wrong.
	var request *confirmRequest
	if err := json.Unmarshal(body, &request); err != nil || request == nil ||
		request.EventID == "" || request.DeviceToken == "" {
		writeError(w, http.StatusBadRequest, "invalid_request",
			"the body must be a JSON object with event_id and device_token")
		return
	}

	// The provider counts the seconds, and the fraction of a second is the
	// rest of it.
	seconds := int64(request.DeliveredAt)
	confirmation := delivery.Confirmation{
		EventID:     request.EventID,
		Token:       request.DeviceToken,
		DeliveredAt: time.Unix(seconds, int64((request.DeliveredAt-float64(seconds))*1e9)),
		Status:      request.Status,
	}
	nameEvent(r.Context(), request.EventID)
	if _, err := s.confirmations.Confirm(r.Context(), confirmation); err != nil {
		// The confirmation is lost, and the log says why.
		s.log.ErrorContext(r.Context(), "recording a delivery confirmation", "error", err,
			"event_id", confirmation.EventID, "token", confirmation.Token)
	}

	w.WriteHeader(http.StatusAccepted)
}
