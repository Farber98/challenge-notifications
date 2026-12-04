package deviceregistry_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/Farber98/challenge-notifications/internal/deviceregistry"
	"github.com/Farber98/challenge-notifications/internal/store"
)

// fakeStore records what the service asked for.
type fakeStore struct {
	device   store.Device
	err      error
	called   bool
	userID   string
	token    string
	platform string
}

func (f *fakeStore) RegisterDevice(ctx context.Context, userID, token, platform string) (store.Device, error) {
	f.called = true
	f.userID, f.token, f.platform = userID, token, platform
	return f.device, f.err
}

func TestRegisterRequiresAUserAndAToken(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		userID string
		token  string
	}{
		{"no user", "", "tok_a"},
		{"no token", "user_1", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeStore{}
			service := deviceregistry.New(fake, quietLogger())

			_, err := service.Register(context.Background(), tc.userID, tc.token, "ios")
			if !errors.Is(err, deviceregistry.ErrInvalidRequest) {
				t.Fatalf("err = %v, want ErrInvalidRequest", err)
			}
			if fake.called {
				t.Error("the store was called, want nothing written")
			}
		})
	}
}

func TestRegisterDefaultsThePlatform(t *testing.T) {
	t.Parallel()
	fake := &fakeStore{}
	service := deviceregistry.New(fake, quietLogger())

	if _, err := service.Register(context.Background(), "user_1", "tok_a", ""); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if fake.platform != "ios" {
		t.Errorf("platform = %q, want ios", fake.platform)
	}
}

func TestRegisterKeepsTheGivenPlatform(t *testing.T) {
	t.Parallel()
	fake := &fakeStore{}
	service := deviceregistry.New(fake, quietLogger())

	if _, err := service.Register(context.Background(), "user_1", "tok_a", "android"); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if fake.platform != "android" {
		t.Errorf("platform = %q, want android", fake.platform)
	}
}

func TestRegisterForwardsTheArgumentsUnchanged(t *testing.T) {
	t.Parallel()
	fake := &fakeStore{}
	service := deviceregistry.New(fake, quietLogger())

	if _, err := service.Register(context.Background(), "user_1", "  MiXeD  ", "ios"); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if fake.token != "  MiXeD  " {
		t.Errorf("token = %q, want it byte-identical", fake.token)
	}
	if fake.userID != "user_1" {
		t.Errorf("user_id = %q, want it forwarded", fake.userID)
	}
}

func TestRegisterMapsAConflict(t *testing.T) {
	t.Parallel()
	fake := &fakeStore{err: store.ErrConflict}
	service := deviceregistry.New(fake, quietLogger())

	_, err := service.Register(context.Background(), "user_1", "tok_a", "ios")
	if !errors.Is(err, deviceregistry.ErrConflict) {
		t.Fatalf("err = %v, want ErrConflict", err)
	}
}

// A store failure that is not a conflict stays a failure.
func TestRegisterPassesAStoreFailureThrough(t *testing.T) {
	t.Parallel()
	failure := errors.New("the database is down")
	fake := &fakeStore{err: failure}
	service := deviceregistry.New(fake, quietLogger())

	_, err := service.Register(context.Background(), "user_1", "tok_a", "ios")
	if !errors.Is(err, failure) {
		t.Errorf("err = %v, want the store failure", err)
	}
	if errors.Is(err, deviceregistry.ErrConflict) {
		t.Error("err = ErrConflict, want the store failure")
	}
}

func TestRegisterReturnsTheDevice(t *testing.T) {
	t.Parallel()
	want := store.Device{Token: "tok_a", UserID: "user_1", Platform: "ios", State: store.DeviceActive}
	fake := &fakeStore{device: want}
	service := deviceregistry.New(fake, quietLogger())

	got, err := service.Register(context.Background(), "user_1", "tok_a", "ios")
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if got != want {
		t.Errorf("device = %+v, want %+v", got, want)
	}
}

// quietLogger keeps the service's log lines out of the test output.
func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
