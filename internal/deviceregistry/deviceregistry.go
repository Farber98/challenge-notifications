// Package deviceregistry owns device tokens.
//
// A token identifies one device and belongs to one user. This package
// registers tokens and removes them.
package deviceregistry

import (
	"context"
	"errors"
	"log/slog"

	"github.com/Farber98/challenge-notifications/internal/store"
)

// ErrInvalidRequest means the request could not be accepted.
var ErrInvalidRequest = errors.New("user_id and token are required")

// ErrConflict means the token is registered to another user.
var ErrConflict = errors.New("device token is registered to another user")

// Store is the part of the durable state this package needs.
type Store interface {
	RegisterDevice(ctx context.Context, userID, token, platform string) (store.Device, error)
	RemoveDevice(ctx context.Context, token string) error
}

// Service owns the rules for device tokens.
type Service struct {
	store Store
	log   *slog.Logger
}

// New builds the service.
func New(devices Store, log *slog.Logger) *Service {
	return &Service{store: devices, log: log}
}

// Register binds a token to a user, and returns the device as it is stored.
func (s *Service) Register(ctx context.Context, userID, token, platform string) (store.Device, error) {
	// Empty is the only rejection: both strings are minted elsewhere, and
	// the user id has to match the event's recipient byte for byte.
	if userID == "" || token == "" {
		return store.Device{}, ErrInvalidRequest
	}
	if platform == "" {
		platform = "ios"
	}

	device, err := s.store.RegisterDevice(ctx, userID, token, platform)
	if errors.Is(err, store.ErrConflict) {
		return store.Device{}, ErrConflict
	}
	if err != nil {
		return store.Device{}, err
	}

	s.log.InfoContext(ctx, "device registered",
		"token", token, "user_id", userID, "platform", platform)
	return device, nil
}

// Remove withdraws a token from service.
func (s *Service) Remove(ctx context.Context, token string) error {
	if err := s.store.RemoveDevice(ctx, token); err != nil {
		return err
	}

	s.log.InfoContext(ctx, "device removed", "token", token)
	return nil
}
