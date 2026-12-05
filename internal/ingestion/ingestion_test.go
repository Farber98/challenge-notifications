package ingestion_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/Farber98/challenge-notifications/internal/ingestion"
	"github.com/Farber98/challenge-notifications/internal/store"
)

// fakeStore records what the service asked for.
type fakeStore struct {
	event       store.Event
	called      bool
	hasDeadline bool
	deadline    time.Time
}

func (f *fakeStore) AcceptEvent(ctx context.Context, ev store.Event) (store.AcceptResult, error) {
	f.called = true
	f.event = ev
	f.deadline, f.hasDeadline = ctx.Deadline()
	return store.AcceptResult{}, nil
}

// An event with no event id or no recipient is refused, and nothing is
// written.
func TestAcceptRequiresAnEventIDAndARecipient(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name      string
		eventID   string
		recipient string
	}{
		{"no event id", "", "user_1"},
		{"no recipient", "evt_1", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeStore{}
			service := ingestion.New(fake, quietLogger())

			err := service.Accept(context.Background(), store.Event{
				EventID:         tc.eventID,
				RecipientUserID: tc.recipient,
			})
			if !errors.Is(err, ingestion.ErrInvalidRequest) {
				t.Fatalf("err = %v, want ErrInvalidRequest", err)
			}
			if fake.called {
				t.Error("the store was called, want nothing written")
			}
		})
	}
}

// A priority of high keeps the high lane.
func TestAcceptKeepsTheHighLane(t *testing.T) {
	t.Parallel()
	fake := &fakeStore{}
	service := ingestion.New(fake, quietLogger())

	if err := service.Accept(context.Background(), event(store.PriorityHigh)); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if fake.event.Priority != store.PriorityHigh {
		t.Errorf("priority = %q, want %q", fake.event.Priority, store.PriorityHigh)
	}
}

// An absent priority takes the normal lane.
func TestAcceptNormalisesAnAbsentPriority(t *testing.T) {
	t.Parallel()
	fake := &fakeStore{}
	service := ingestion.New(fake, quietLogger())

	if err := service.Accept(context.Background(), event("")); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if fake.event.Priority != store.PriorityNormal {
		t.Errorf("priority = %q, want %q", fake.event.Priority, store.PriorityNormal)
	}
}

// An unknown priority takes the normal lane, and a warning names the event
// and the priority.
func TestAcceptNormalisesAnUnknownPriority(t *testing.T) {
	t.Parallel()
	var lines bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&lines, nil))
	fake := &fakeStore{}
	service := ingestion.New(fake, logger)

	if err := service.Accept(context.Background(), event("urgent")); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if fake.event.Priority != store.PriorityNormal {
		t.Errorf("priority = %q, want %q", fake.event.Priority, store.PriorityNormal)
	}
	warning := logLine(t, lines.String(), "unknown priority")
	for _, field := range []string{`"event_id":"evt_1"`, `"priority":"urgent"`} {
		if !strings.Contains(warning, field) {
			t.Errorf("the warning has no %s:\n%s", field, warning)
		}
	}
}

// The store call carries the ingestion deadline, so a database that stalls
// cannot hold the request open.
func TestAcceptGivesTheStoreADeadline(t *testing.T) {
	t.Parallel()
	fake := &fakeStore{}
	service := ingestion.New(fake, quietLogger())

	if err := service.Accept(context.Background(), event(store.PriorityNormal)); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if !fake.hasDeadline {
		t.Fatal("the store call had no deadline")
	}
	// The deadline is 2s, not a token one: a deadline too short would fail
	// every real store call.
	left := time.Until(fake.deadline)
	if left <= time.Second || left > 2*time.Second {
		t.Errorf("the deadline is %v away, want it within 2s", left)
	}
}

// event is an event the ingestion accepts, with the given priority.
func event(priority string) store.Event {
	return store.Event{
		EventID:         "evt_1",
		RecipientUserID: "user_1",
		Title:           "Fall detected, Room 14",
		Body:            "Mrs. Hansen, please check immediately",
		Priority:        priority,
		OccurredAt:      "2026-05-23T18:53:49Z",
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
