package deviceregistry_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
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

func (f *fakeStore) RemoveDevice(ctx context.Context, token string) error {
	f.called = true
	f.token = token
	return f.err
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

// The token reaches the store unchanged: it is the identity, and the bytes
// that were registered are the bytes we look up.
func TestRemoveForwardsTheTokenUnchanged(t *testing.T) {
	t.Parallel()
	fake := &fakeStore{}
	service := deviceregistry.New(fake, quietLogger())

	if err := service.Remove(context.Background(), "tok/with/slash"); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if fake.token != "tok/with/slash" {
		t.Errorf("token = %q, want it forwarded unchanged", fake.token)
	}
}

// A store failure stays a failure: the caller must not be told the device is
// out of service when it is not.
func TestRemovePassesAStoreFailureThrough(t *testing.T) {
	t.Parallel()
	failure := errors.New("the database is down")
	fake := &fakeStore{err: failure}
	service := deviceregistry.New(fake, quietLogger())

	if err := service.Remove(context.Background(), "tok_a"); !errors.Is(err, failure) {
		t.Errorf("err = %v, want the store failure", err)
	}
}

// A registration and a removal each write one line, and the line names the
// device: the token is in it, and the access log keeps it out of the rest.
func TestEachChangeLogsTheDevice(t *testing.T) {
	t.Parallel()
	var lines bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&lines, nil))
	fake := &fakeStore{device: store.Device{
		Token: "tok_a", UserID: "user_1", Platform: "ios", State: store.DeviceActive,
	}}
	service := deviceregistry.New(fake, logger)

	if _, err := service.Register(context.Background(), "user_1", "tok_a", "ios"); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := service.Remove(context.Background(), "tok_a"); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	registered := logLine(t, lines.String(), "device registered")
	for _, field := range []string{`"token":"tok_a"`, `"user_id":"user_1"`, `"platform":"ios"`} {
		if !strings.Contains(registered, field) {
			t.Errorf("the registration line has no %s:\n%s", field, registered)
		}
	}
	removed := logLine(t, lines.String(), "device removed")
	if !strings.Contains(removed, `"token":"tok_a"`) {
		t.Errorf("the removal line has no token:\n%s", removed)
	}
	if got := strings.Count(lines.String(), `"msg":"device `); got != 2 {
		t.Errorf("the log has %d device lines, want one per change:\n%s", got, lines.String())
	}
}

// logLine returns the line the logger wrote for one message.
func logLine(t *testing.T, lines, message string) string {
	t.Helper()
	for line := range strings.SplitSeq(lines, "\n") {
		if strings.Contains(line, `"msg":"`+message+`"`) {
			return line
		}
	}
	t.Fatalf("the log has no %q line:\n%s", message, lines)
	return ""
}

// quietLogger keeps the service's log lines out of the test output.
func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
