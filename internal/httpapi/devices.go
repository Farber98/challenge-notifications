package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/Farber98/challenge-notifications/internal/deviceregistry"
)

// registerDeviceRequest is the body of POST /devices.
type registerDeviceRequest struct {
	UserID   string `json:"user_id"`
	Token    string `json:"token"`
	Platform string `json:"platform"`
}

// registerDeviceResponse carries what the client cannot already know. The
// token stays out: the client sent it, and the response carries nothing the
// client does not already have.
type registerDeviceResponse struct {
	State     string    `json:"state"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// registerDevice binds a token to a user.
func (s *Server) registerDevice(w http.ResponseWriter, r *http.Request) {
	body, ok := readBody(w, r)
	if !ok {
		return
	}

	var request *registerDeviceRequest
	if err := json.Unmarshal(body, &request); err != nil || request == nil {
		writeError(w, http.StatusBadRequest, "invalid_request",
			"the body must be a JSON object with user_id and token")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), dbTimeout)
	defer cancel()

	device, err := s.devices.Register(ctx, request.UserID, request.Token, request.Platform)
	switch {
	case errors.Is(err, deviceregistry.ErrInvalidRequest):
		writeError(w, http.StatusBadRequest, "invalid_request", "user_id and token are required")
		return
	case errors.Is(err, deviceregistry.ErrConflict):
		writeError(w, http.StatusConflict, "device_token_conflict",
			"that token is registered to another user")
		return
	case err != nil:
		s.log.ErrorContext(r.Context(), "registering a device", "error", err,
			"token", request.Token)
		writeError(w, http.StatusInternalServerError, "internal_error", "could not register the device")
		return
	}

	writeJSON(w, http.StatusCreated, registerDeviceResponse{
		State:     string(device.State),
		CreatedAt: device.CreatedAt.UTC(),
		UpdatedAt: device.UpdatedAt.UTC(),
	})
}

// removeDevice withdraws a device token from its owner.
//
// The answer is 204 whatever the device was: the caller wants the device out
// of service, and that is true either way.
func (s *Server) removeDevice(w http.ResponseWriter, r *http.Request) {
	token := r.PathValue("token")
	ctx, cancel := context.WithTimeout(r.Context(), dbTimeout)
	defer cancel()

	if err := s.devices.Remove(ctx, token); err != nil {
		s.log.ErrorContext(r.Context(), "removing a device", "error", err,
			"token", token)
		writeError(w, http.StatusInternalServerError, "internal_error", "could not remove the device")
		return
	}

	w.WriteHeader(http.StatusNoContent)
}
