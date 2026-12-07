package delivery_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Farber98/challenge-notifications/internal/delivery"
	"github.com/Farber98/challenge-notifications/internal/gateway"
	"github.com/Farber98/challenge-notifications/internal/store"
)

// The push carries what the claimed row holds, so the phone gets the event.
func TestThePushBodyCarriesTheClaimedRow(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	dispatch(t, service, st)

	pushes := gw.pushes()
	if len(pushes) != 1 {
		t.Fatalf("pushes = %d, want one", len(pushes))
	}
	want := gateway.Push{
		DeviceToken: "tok_a",
		Platform:    "ios",
		EventID:     "evt_1",
		Title:       "Fall detected, Room 14",
		Body:        "Mrs. Hansen, please check immediately",
		Priority:    "high",
	}
	if pushes[0] != want {
		t.Errorf("the body = %+v, want %+v", pushes[0], want)
	}
}

// A push the gateway accepts leaves the row delivered.
func TestAPushThatAnswers202IsRecordedAsDelivered(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	got := dispatch(t, service, st)

	if got.state != store.DeliveryDelivered {
		t.Errorf("state = %q, want %q", got.state, store.DeliveryDelivered)
	}
	if got.status != http.StatusAccepted {
		t.Errorf("last status = %d, want %d", got.status, http.StatusAccepted)
	}
}

// The worker stops claiming when the context ends.
func TestTheWorkerStopsClaimingWhenTheContextEnds(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		service.Run(ctx)
		close(done)
	}()

	<-st.records
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the worker did not stop when the context ended")
	}

	before := st.claimCount()
	time.Sleep(150 * time.Millisecond)
	if after := st.claimCount(); after != before {
		t.Errorf("the worker claimed %d more times after the context ended, want none", after-before)
	}
}

// A worker keeps claiming after a claim that found nothing: an empty queue
// is not the end of the work.
func TestTheWorkerKeepsClaimingAfterAnEmptyClaim(t *testing.T) {
	t.Parallel()
	st := newFakeStore()
	gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go service.Run(ctx)

	// the worker polls an empty queue, and the work arrives after that
	waitForClaims(t, st, 1)
	st.give(claimed("evt_1", "tok_a", 1))

	select {
	case got := <-st.records:
		if got.state != store.DeliveryDelivered {
			t.Errorf("state = %q, want %q", got.state, store.DeliveryDelivered)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the worker did not pick up the row that arrived after an empty claim")
	}
}

// The retry delay doubles with each attempt and stops at the cap.
func TestTheRetryDelayDoublesAndStopsAtTheCap(t *testing.T) {
	t.Parallel()
	cases := []struct {
		attempts int
		want     time.Duration
	}{
		{1, 200 * time.Millisecond},
		{2, 400 * time.Millisecond},
		{3, 800 * time.Millisecond},
		{6, 5 * time.Second},
	}
	for _, c := range cases {
		t.Run(strconv.Itoa(c.attempts), func(t *testing.T) {
			t.Parallel()
			st := newFakeStore(claimed("evt_1", "tok_a", c.attempts))
			gw := &fakeGateway{answers: []answer{{status: http.StatusInternalServerError}}}

			service := delivery.New(st, gw, 1, 16, quietLogger())
			started := time.Now()
			got := dispatch(t, service, st)

			if got.state != store.DeliveryPending {
				t.Errorf("state = %q, want %q", got.state, store.DeliveryPending)
			}
			waited := got.at.Sub(started)
			if waited < c.want || waited > c.want+time.Second {
				t.Errorf("the next attempt is %s away, want %s", waited, c.want)
			}
		})
	}
}

// A gateway error leaves the row pending, with the status the gateway gave.
func TestAFailedPushIsRecordedAsPendingWithItsStatus(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusInternalServerError}}}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	started := time.Now()
	got := dispatch(t, service, st)

	if got.state != store.DeliveryPending {
		t.Errorf("state = %q, want %q", got.state, store.DeliveryPending)
	}
	if got.status != http.StatusInternalServerError {
		t.Errorf("last status = %d, want %d", got.status, http.StatusInternalServerError)
	}
	if !got.at.After(started) {
		t.Errorf("the next attempt is at %s, want it in the future", got.at)
	}
}

// A gateway that is unavailable is retried like a gateway that failed.
func TestAServiceUnavailableIsRetriedLikeAServerError(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusServiceUnavailable}}}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	got := dispatch(t, service, st)

	if got.state != store.DeliveryPending {
		t.Errorf("state = %q, want %q", got.state, store.DeliveryPending)
	}
	if got.status != http.StatusServiceUnavailable {
		t.Errorf("last status = %d, want %d", got.status, http.StatusServiceUnavailable)
	}
}

// A push that got no answer is retried, not delivered.
func TestAPushThatGotNoAnswerIsRetried(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{err: context.DeadlineExceeded}}}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	started := time.Now()
	got := dispatch(t, service, st)

	if got.state != store.DeliveryPending {
		t.Errorf("state = %q, want %q", got.state, store.DeliveryPending)
	}
	if got.status != 0 {
		t.Errorf("last status = %d, want 0: no response arrived", got.status)
	}
	if waited := got.at.Sub(started); waited < 200*time.Millisecond {
		t.Errorf("the next attempt is %s away, want the backoff", waited)
	}
}

// The worker claims the number of rows it was given.
func TestTheWorkerClaimsTheBatchItWasGiven(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}

	service := delivery.New(st, gw, 1, 64, quietLogger())
	dispatch(t, service, st)

	if got := st.claimedLimit(); got != 64 {
		t.Errorf("the claim asked for %d rows, want the batch it was given", got)
	}
}

// The outcome write gets its own budget: a push that used the whole push
// budget must still be able to write its row.
func TestTheOutcomeWriteGetsItsOwnBudget(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{err: context.DeadlineExceeded, delay: time.Second}}}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	got := dispatch(t, service, st)

	if got.deadline.IsZero() {
		t.Fatal("the row was not recorded")
	}
	if left := time.Until(got.deadline); left < 9500*time.Millisecond {
		t.Errorf("the write had %s left, want a full budget", left)
	}
}

// A delivery that runs out of attempts is logged at error level, naming the
// event and the device: the notification was lost.
func TestADeliveryThatRunsOutOfAttemptsIsLoggedAtErrorLevel(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 10))
	gw := &fakeGateway{answers: []answer{{status: http.StatusInternalServerError}}}
	logs := &logCapture{}

	service := delivery.New(st, gw, 1, 16, slog.New(slog.NewJSONHandler(logs, nil)))
	dispatch(t, service, st)

	line := logs.String()
	if !strings.Contains(line, `"level":"ERROR"`) {
		t.Errorf("the log = %s, want an error level", line)
	}
	if !strings.Contains(line, `"event_id":"evt_1"`) || !strings.Contains(line, `"token":"tok_a"`) {
		t.Errorf("the log = %s, want the event and the device named", line)
	}
}

// A rate-limited push waits for the delay the gateway asked for.
func TestARateLimitedPushIsScheduledAfterTheGatewaysDelay(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusTooManyRequests, retry: time.Second}}}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	started := time.Now()
	got := dispatch(t, service, st)

	if got.state != store.DeliveryPending {
		t.Errorf("state = %q, want %q", got.state, store.DeliveryPending)
	}
	waited := got.at.Sub(started)
	if waited < time.Second || waited > 2*time.Second {
		t.Errorf("the next attempt is %s away, want the gateway's second", waited)
	}
}

// A rate-limited push with no delay of its own falls back to the backoff.
func TestARateLimitedPushWithoutADelayFallsBackToTheBackoff(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusTooManyRequests}}}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	started := time.Now()
	got := dispatch(t, service, st)

	waited := got.at.Sub(started)
	if waited < 200*time.Millisecond || waited > time.Second+200*time.Millisecond {
		t.Errorf("the next attempt is %s away, want the backoff", waited)
	}
}

// A rate-limited push is retried past the budget: the gateway asked us to
// wait, not to give up.
func TestARateLimitedPushIsRetriedPastTheBudget(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 10))
	gw := &fakeGateway{answers: []answer{{status: http.StatusTooManyRequests, retry: time.Second}}}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	got := dispatch(t, service, st)

	if got.state != store.DeliveryPending {
		t.Errorf("state = %q, want %q", got.state, store.DeliveryPending)
	}
}

// A rate-limited push is recorded with the status the gateway gave.
func TestARateLimitedPushIsRecordedWithItsStatus(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusTooManyRequests, retry: time.Second}}}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	got := dispatch(t, service, st)

	if got.status != http.StatusTooManyRequests {
		t.Errorf("last status = %d, want %d", got.status, http.StatusTooManyRequests)
	}
}

// The attempt that spends the budget fails the delivery; the one before it
// does not.
func TestTheAttemptThatSpendsTheBudgetFailsTheDelivery(t *testing.T) {
	t.Parallel()
	cases := []struct {
		attempts int
		want     store.DeliveryState
	}{
		{9, store.DeliveryPending},
		{10, store.DeliveryFailed},
	}
	for _, c := range cases {
		t.Run(string(c.want), func(t *testing.T) {
			t.Parallel()
			st := newFakeStore(claimed("evt_1", "tok_a", c.attempts))
			gw := &fakeGateway{answers: []answer{{status: http.StatusInternalServerError}}}

			service := delivery.New(st, gw, 1, 16, quietLogger())
			got := dispatch(t, service, st)

			if got.state != c.want {
				t.Errorf("state = %q, want %q", got.state, c.want)
			}
		})
	}
}

// A pair whose first attempt got no answer is delivered by the second.
func TestAPairWhoseFirstAttemptGotNoAnswerIsDeliveredByTheSecond(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1), claimed("evt_1", "tok_a", 2))
	gw := &fakeGateway{answers: []answer{
		{err: context.DeadlineExceeded},
		{status: http.StatusAccepted},
	}}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	first := dispatch(t, service, st)
	if first.state != store.DeliveryPending {
		t.Errorf("the first attempt left %q, want %q", first.state, store.DeliveryPending)
	}
	second := dispatch(t, service, st)
	if second.state != store.DeliveryDelivered {
		t.Errorf("the second attempt left %q, want %q", second.state, store.DeliveryDelivered)
	}
}

// A request the gateway refuses is a terminal failure: sending it again gets
// the same answer.
func TestABadRequestFailsTheDelivery(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusBadRequest}}}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	got := dispatch(t, service, st)

	if got.state != store.DeliveryFailed {
		t.Errorf("state = %q, want %q", got.state, store.DeliveryFailed)
	}
}

// A refused request is recorded with the status the gateway gave.
func TestABadRequestIsRecordedWithItsStatus(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusBadRequest}}}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	got := dispatch(t, service, st)

	if got.status != http.StatusBadRequest {
		t.Errorf("last status = %d, want %d", got.status, http.StatusBadRequest)
	}
}

// A refused request is logged at error level, naming the event and the
// device: the request was ours.
func TestARefusedRequestIsLoggedAtErrorLevel(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusBadRequest}}}
	logs := &logCapture{}

	service := delivery.New(st, gw, 1, 16, slog.New(slog.NewJSONHandler(logs, nil)))
	dispatch(t, service, st)

	line := logs.String()
	if !strings.Contains(line, `"level":"ERROR"`) {
		t.Errorf("the log = %s, want an error level", line)
	}
	if !strings.Contains(line, `"event_id":"evt_1"`) || !strings.Contains(line, `"token":"tok_a"`) {
		t.Errorf("the log = %s, want the event and the device named", line)
	}
}

// A gone token is a device transition: the device leaves the fan-out and the
// row is not written as a delivery outcome.
func TestAGoneAnswerExpiresTheDeviceAndRecordsNothing(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusGone}}}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go service.Run(ctx)

	select {
	case token := <-st.expired:
		if token != "tok_a" {
			t.Errorf("the expired token = %q, want tok_a", token)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the device was not expired")
	}

	select {
	case got := <-st.records:
		t.Errorf("the row was recorded as %q, want nothing recorded", got.state)
	case <-time.After(100 * time.Millisecond):
	}
}

// A claim that fails once is claimed again.
func TestAClaimThatFailsOnceIsClaimedAgain(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	st.failClaim = 1
	gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	got := dispatch(t, service, st)

	if got.state != store.DeliveryDelivered {
		t.Errorf("state = %q, want %q", got.state, store.DeliveryDelivered)
	}
}

// A record that fails once is written on the second try.
func TestARecordThatFailsOnceIsWrittenOnTheSecondTry(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	st.failRecord = 1
	gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	got := dispatch(t, service, st)

	if got.state != store.DeliveryDelivered {
		t.Errorf("state = %q, want %q", got.state, store.DeliveryDelivered)
	}
}

// An expiry that fails once is retried.
func TestAnExpiryThatFailsOnceIsRetried(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	st.failExpire = 1
	gw := &fakeGateway{answers: []answer{{status: http.StatusGone}}}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go service.Run(ctx)

	select {
	case token := <-st.expired:
		if token != "tok_a" {
			t.Errorf("the expired token = %q, want tok_a", token)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the device was not expired")
	}
}

// A delivery that moved on is logged at warning level, naming the event and
// the device.
func TestADeliveryThatMovedOnIsLogged(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	st.movedOn = true
	gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}
	logs := &logCapture{}

	service := delivery.New(st, gw, 1, 16, slog.New(slog.NewJSONHandler(logs, nil)))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go service.Run(ctx)

	line := waitForLog(t, logs, "moved on")
	if !strings.Contains(line, `"level":"WARN"`) {
		t.Errorf("the log = %s, want a warning level", line)
	}
	if !strings.Contains(line, `"event_id":"evt_1"`) || !strings.Contains(line, `"token":"tok_a"`) {
		t.Errorf("the log = %s, want the event and the device named", line)
	}
}

// A push in flight when the worker is cancelled still records its outcome.
func TestAPushInFlightWhenTheWorkerIsCancelledStillRecordsItsOutcome(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{
		answers: []answer{{status: http.StatusAccepted, delay: time.Second}},
		started: make(chan struct{}, 1),
	}

	service := delivery.New(st, gw, 1, 16, quietLogger())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go service.Run(ctx)

	// Wait for the push to be under way, then stop the worker under it.
	select {
	case <-gw.started:
	case <-time.After(2 * time.Second):
		t.Fatal("the push never started")
	}
	cancel()

	select {
	case got := <-st.records:
		if got.state != store.DeliveryDelivered {
			t.Errorf("state = %q, want %q", got.state, store.DeliveryDelivered)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the outcome was not recorded")
	}
}

// dispatch runs the service until it records one outcome.
func dispatch(t *testing.T, service *delivery.Service, st *fakeStore) record {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go service.Run(ctx)

	select {
	case got := <-st.records:
		return got
	case <-time.After(2 * time.Second):
		t.Fatal("the delivery was not recorded in time")
		return record{}
	}
}

// record is one outcome the store was asked to write.
type record struct {
	eventID  string
	token    string
	state    store.DeliveryState
	at       time.Time
	status   int
	deadline time.Time
}

// errStore is the failure the fake store hands out.
var errStore = errors.New("the store is unavailable")

// fakeStore is the store the delivery package sees.
type fakeStore struct {
	mu         sync.Mutex
	queue      []store.ClaimedDelivery
	claims     int
	limit      int
	failClaim  int
	failRecord int
	failExpire int
	movedOn    bool
	records    chan record
	expired    chan string
}

func newFakeStore(queue ...store.ClaimedDelivery) *fakeStore {
	return &fakeStore{
		queue:   queue,
		records: make(chan record, 16),
		expired: make(chan string, 16),
	}
}

func (f *fakeStore) Claim(ctx context.Context, limit int) ([]store.ClaimedDelivery, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.claims++
	f.limit = limit
	if f.failClaim > 0 {
		f.failClaim--
		return nil, errStore
	}
	if len(f.queue) == 0 {
		return nil, nil
	}
	n := min(limit, len(f.queue))
	out := f.queue[:n]
	f.queue = f.queue[n:]
	return out, nil
}

func (f *fakeStore) Record(ctx context.Context, eventID, token string, state store.DeliveryState, at time.Time, lastStatus int) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	f.mu.Lock()
	movedOn := f.movedOn
	fail := f.failRecord > 0
	if fail {
		f.failRecord--
	}
	f.mu.Unlock()
	if fail {
		return false, errStore
	}
	if movedOn {
		return false, nil
	}
	deadline, _ := ctx.Deadline()
	f.records <- record{eventID: eventID, token: token, state: state, at: at, status: lastStatus, deadline: deadline}
	return true, nil
}

func (f *fakeStore) ExpireDevice(ctx context.Context, eventID, token string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	fail := f.failExpire > 0
	if fail {
		f.failExpire--
	}
	f.mu.Unlock()
	if fail {
		return errStore
	}
	f.expired <- token
	return nil
}

// give adds a row to the queue, so a test can hand work to a worker that
// already found the queue empty.
func (f *fakeStore) give(row store.ClaimedDelivery) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queue = append(f.queue, row)
}

func (f *fakeStore) claimCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.claims
}

func (f *fakeStore) claimedLimit() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.limit
}

// answer is one scripted gateway answer.
type answer struct {
	status int
	retry  time.Duration
	err    error
	delay  time.Duration
}

// fakeGateway is the push gateway the delivery package sees.
type fakeGateway struct {
	mu      sync.Mutex
	answers []answer
	sent    []gateway.Push
	started chan struct{}
}

func (f *fakeGateway) Push(ctx context.Context, p gateway.Push) (gateway.Result, error) {
	f.mu.Lock()
	f.sent = append(f.sent, p)
	if len(f.answers) == 0 {
		f.mu.Unlock()
		f.signalStarted()
		return gateway.Result{Status: http.StatusAccepted}, nil
	}
	a := f.answers[0]
	f.answers = f.answers[1:]
	f.mu.Unlock()
	f.signalStarted()

	if a.delay > 0 {
		time.Sleep(a.delay)
	}
	if err := ctx.Err(); err != nil {
		return gateway.Result{}, err
	}
	return gateway.Result{Status: a.status, RetryAfter: a.retry}, a.err
}

// signalStarted says the push is under way.
func (f *fakeGateway) signalStarted() {
	if f.started == nil {
		return
	}
	select {
	case f.started <- struct{}{}:
	default:
	}
}

func (f *fakeGateway) pushes() []gateway.Push {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sent
}

// waitForClaims waits until the store has been asked for work at least n
// times.
func waitForClaims(t *testing.T, st *fakeStore, n int) {
	t.Helper()
	for range 200 {
		if st.claimCount() >= n {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("the store was asked for work %d times, want %d", st.claimCount(), n)
}

// claimed is a delivery row a worker was handed.
func claimed(eventID, token string, attempts int) store.ClaimedDelivery {
	return store.ClaimedDelivery{
		EventID:  eventID,
		Token:    token,
		Attempts: attempts,
		Title:    "Fall detected, Room 14",
		Body:     "Mrs. Hansen, please check immediately",
		Priority: "high",
		Platform: "ios",
	}
}

// quietLogger keeps the test output clean.
func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// logCapture collects the lines a service logs, and can be read while the
// service is still writing.
type logCapture struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (c *logCapture) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.Write(p)
}

func (c *logCapture) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}

// waitForLog waits for the capture to hold a phrase.
func waitForLog(t *testing.T, logs *logCapture, phrase string) string {
	t.Helper()
	for range 200 {
		if line := logs.String(); strings.Contains(line, phrase) {
			return line
		}
		time.Sleep(10 * time.Millisecond)
	}
	line := logs.String()
	t.Fatalf("the log never held %q: %s", phrase, line)
	return line
}
