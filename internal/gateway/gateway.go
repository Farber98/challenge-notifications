// Package gateway talks to the push gateway.
//
// The client speaks HTTP and nothing else: it reports the status it got and
// the delay the gateway asked for. What either of them means belongs to the
// delivery package.
package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Timeout is how long a push may take before we give up on it. It is under
// the provider's window, so a drop is ours to retry rather than the
// provider's to finish.
const Timeout = 10 * time.Second

// Window is how long the provider answers a push: it answers every push
// inside this window or drops it. A push it took is confirmed inside it.
const Window = 30 * time.Second

// idleConnections is the idle pool kept per host, sized for the default
// in-flight count. It is a floor for reuse, not a ceiling on concurrency.
const idleConnections = 2048

// Push is the body of one push.
type Push struct {
	DeviceToken string `json:"device_token"`
	Platform    string `json:"platform"`
	EventID     string `json:"event_id"`
	Title       string `json:"title"`
	Body        string `json:"body"`
	Priority    string `json:"priority"`
}

// pushBody is what the provider reads: the push, and where to send the
// delivery confirmation.
type pushBody struct {
	Push
	// The callback URL is absent when the client has none.
	CallbackURL string `json:"callback_url,omitempty"`
}

// Result is what the gateway answered.
type Result struct {
	Status     int
	RetryAfter time.Duration
}

// Attempt is one push the provider logged.
type Attempt struct {
	EventID string
	Token   string
	// The provider's status. Zero when the provider logged the request
	// without answering it.
	Status int
}

// attempt is one entry of the provider's log as the provider writes it.
type attempt struct {
	EventID string `json:"event_id"`
	Token   string `json:"token"`
	Status  status `json:"status"`
}

// status is the provider's status for one logged push: a number when the
// provider answers, a word or null when it logs the request without answering
// it. A word or null reads as zero, the same zero the store uses for a pair
// whose push got no answer. A shape we do not understand fails the read,
// because it must not read as "not accepted".
type status int

func (s *status) UnmarshalJSON(data []byte) error {
	text := strings.TrimSpace(string(data))
	if strings.HasPrefix(text, `"`) {
		var word string
		if err := json.Unmarshal(data, &word); err != nil {
			return err
		}
		// A number the provider wrote as a word is still that number.
		if number, err := strconv.Atoi(word); err == nil {
			*s = status(number)
			return nil
		}
		*s = 0
		return nil
	}
	// Null is the provider saying it has no status: it logged the request
	// without answering it.
	if text == "null" {
		*s = 0
		return nil
	}
	number, err := strconv.Atoi(text)
	if err != nil {
		return fmt.Errorf("the provider's status %s is not a number or a word", text)
	}
	*s = status(number)
	return nil
}

// Options holds the client's settings.
type Options struct {
	// BaseURL is where the provider listens.
	BaseURL string
	// Timeout bounds one push.
	Timeout time.Duration
	// CallbackURL is where the provider sends the delivery confirmation.
	CallbackURL string
}

// Client is the push gateway client.
type Client struct {
	baseURL     string
	callbackURL string
	http        *http.Client
}

// New builds a client.
func New(opts Options) *Client {
	// The default transport knows things a hand-built one does not: the
	// proxy from the environment, HTTP/2 and the dial timeout.
	transport := http.DefaultTransport
	if base, ok := transport.(*http.Transport); ok {
		// The default keeps two idle connections per host, which would reopen
		// one for nearly every push. Its global cap of 100 holds the pool
		// back, so both caps move.
		clone := base.Clone()
		clone.MaxIdleConns = idleConnections
		clone.MaxIdleConnsPerHost = idleConnections
		transport = clone
	}

	// The base URL is trimmed of its trailing slash; the callback URL keeps
	// its path, so it is not trimmed.
	return &Client{
		baseURL:     strings.TrimRight(opts.BaseURL, "/"),
		callbackURL: opts.CallbackURL,
		http:        &http.Client{Timeout: opts.Timeout, Transport: transport},
	}
}

// Push sends one push and reports what the gateway answered.
func (c *Client) Push(ctx context.Context, p Push) (Result, error) {
	body, err := json.Marshal(pushBody{Push: p, CallbackURL: c.callbackURL})
	if err != nil {
		return Result{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/push", bytes.NewReader(body))
	if err != nil {
		return Result{}, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return Result{}, err
	}
	defer resp.Body.Close()
	// The body is drained so the connection goes back to the pool. A failure
	// costs the connection, not the answer: the status is already ours, and
	// reporting no answer would retry a push the provider already took.
	_, _ = io.Copy(io.Discard, resp.Body)

	res := Result{Status: resp.StatusCode}
	if seconds, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && seconds > 0 {
		res.RetryAfter = time.Duration(seconds) * time.Second
	}
	return res, nil
}

// Attempts returns the pushes the provider has logged. It is the ledger the
// recovery reconciles against: it answers with every attempt the provider
// has seen, so one call answers for every open row.
func (c *Client) Attempts(ctx context.Context) ([]Attempt, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/_stats", nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	// The body is read whole, so the connection goes back to the pool: a
	// ledger read that fails must not cost a connection.
	//
	// shortcut: the read loads the provider's whole log into memory, and the
	// log grows with the run. The provider clears it when it restarts, so it
	// holds one run's attempts. Upgrade to a read that streams the log and
	// keeps only the pairs the caller asks for, if logs are kept across
	// restarts.
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("the provider's log answered %s", resp.Status)
	}

	var body struct {
		Attempts *[]attempt `json:"attempts"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return nil, err
	}
	// A log without the list is a shape we do not understand, and it must
	// not read as "the provider took nothing": that would send every open
	// row again.
	if body.Attempts == nil {
		return nil, errors.New("the provider's log has no attempts list")
	}

	out := make([]Attempt, 0, len(*body.Attempts))
	for _, a := range *body.Attempts {
		out = append(out, Attempt{EventID: a.EventID, Token: a.Token, Status: int(a.Status)})
	}
	return out, nil
}
