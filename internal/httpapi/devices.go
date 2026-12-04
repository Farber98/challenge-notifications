package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/Farber98/challenge-notifications/internal/deviceregistry"
)

// maxBodyBytes caps a request body at 1 MiB.
const maxBodyBytes = 1 << 20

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
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			writeError(w, http.StatusBadRequest, "invalid_request",
				"the request body is larger than 1 MiB")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_request",
			"the body could not be read")
		return
	}

	var request *registerDeviceRequest
	if err := json.Unmarshal(body, &request); err != nil || request == nil {
		writeError(w, http.StatusBadRequest, "invalid_request",
			"the body must be a JSON object with user_id and token")
		return
	}

	device, err := s.devices.Register(r.Context(), request.UserID, request.Token, request.Platform)
	switch {
	case errors.Is(err, deviceregistry.ErrInvalidRequest):
		writeError(w, http.StatusBadRequest, "invalid_request", "user_id and token are required")
		return
	case errors.Is(err, deviceregistry.ErrConflict):
		writeError(w, http.StatusConflict, "device_token_conflict",
			"that token is registered to another user")
		return
	case err != nil:
		s.log.ErrorContext(r.Context(), "registering a device", "error", err)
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
	if err := s.devices.Remove(r.Context(), r.PathValue("token")); err != nil {
		s.log.ErrorContext(r.Context(), "removing a device", "error", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "could not remove the device")
		return
	}

	w.WriteHeader(http.StatusNoContent)
}
