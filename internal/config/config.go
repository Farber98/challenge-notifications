// Package config reads the environment and hands the service a typed
// configuration.
//
// It is the only package that reads environment variables to configure the
// service. Everything else takes its settings as arguments, so tests run
// without a live environment.
package config

import (
	"cmp"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
)

// defaultPort is the port the service listens on when nobody says otherwise.
const defaultPort = "8080"

// Config holds the values an operator can change.
type Config struct {
	DatabaseURL      string
	ListenAddr       string
	GatewayURL       string
	CallbackURL      string
	DeliveryWorkers  int
	DeliveryBatch    int
	IngestPoolSize   int
	DeliveryPoolSize int
}

// Load reads the environment.
func Load() (Config, error) {
	listenAddr := cmp.Or(os.Getenv("LISTEN_ADDR"), ":"+defaultPort)
	cfg := Config{
		DatabaseURL: os.Getenv("DATABASE_URL"),
		ListenAddr:  listenAddr,
		GatewayURL:  cmp.Or(os.Getenv("GATEWAY_URL"), "http://localhost:9000"),
		// The default follows the port we listen on, so the two cannot drift
		// apart and leave the provider calling a port nobody answers.
		CallbackURL: cmp.Or(os.Getenv("CALLBACK_URL"), defaultCallbackBase(listenAddr)),
	}

	// The worker count is how many pushes run at once, and the batch is how
	// many rows one claim takes. The worker count is the in-flight ceiling,
	// and the batch is the claim's size.
	workers, err := positiveInt("DELIVERY_WORKERS", cmp.Or(os.Getenv("DELIVERY_WORKERS"), "128"))
	if err != nil {
		return Config{}, err
	}
	cfg.DeliveryWorkers = workers

	// The batch is the claim's size, and it is not a free setting: a bigger
	// batch delivers more pairs twice.
	batch, err := positiveInt("DELIVERY_BATCH", cmp.Or(os.Getenv("DELIVERY_BATCH"), "16"))
	if err != nil {
		return Config{}, err
	}
	cfg.DeliveryBatch = batch

	// The two paths have their own pool, so each has its own ceiling. The
	// ingest path answers inside a deadline, so its pool is sized for the
	// burst's arrival rate; the delivery path's pool is sized above the
	// claim's peak, so a claim storm cannot starve the outcome write.
	ingestPool, err := positiveInt("INGEST_POOL_SIZE", cmp.Or(os.Getenv("INGEST_POOL_SIZE"), "32"))
	if err != nil {
		return Config{}, err
	}
	cfg.IngestPoolSize = ingestPool

	deliveryPool, err := positiveInt("DELIVERY_POOL_SIZE", cmp.Or(os.Getenv("DELIVERY_POOL_SIZE"), "32"))
	if err != nil {
		return Config{}, err
	}
	cfg.DeliveryPoolSize = deliveryPool

	if _, err := absoluteHTTP("GATEWAY_URL", cfg.GatewayURL); err != nil {
		return Config{}, err
	}

	// The callback URL is the base the provider calls back on, and the path
	// of the endpoint is a constant, so a base with a path of its own would
	// send the confirmation somewhere the service does not serve. A query or
	// a fragment would be swallowed by the path joined to it.
	cfg.CallbackURL = strings.TrimRight(cfg.CallbackURL, "/")
	u, err := absoluteHTTP("CALLBACK_URL", cfg.CallbackURL)
	if err != nil {
		return Config{}, err
	}
	if u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return Config{}, fmt.Errorf(
			"CALLBACK_URL must be the base URL, without a path, a query or a fragment, got %q", cfg.CallbackURL)
	}

	if cfg.DatabaseURL == "" {
		return Config{}, errors.New("DATABASE_URL is required")
	}
	return cfg, nil
}

// defaultCallbackBase is where the provider reaches us when nobody says
// otherwise: localhost, on the port the service listens on.
//
// shortcut: the host is always localhost, so a service bound to one
// interface needs CALLBACK_URL set. Upgrade when the callback URL is
// required rather than defaulted.
func defaultCallbackBase(listenAddr string) string {
	_, port, err := net.SplitHostPort(listenAddr)
	if err != nil || port == "" {
		port = defaultPort
	}
	return "http://localhost:" + port
}

// absoluteHTTP refuses a URL that is not an absolute http URL. A malformed
// one fails later and quietly, so it is refused at startup, with the
// variable's name in the message.
func absoluteHTTP(name, value string) (*url.URL, error) {
	u, err := url.Parse(value)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("%s must be an absolute http URL, got %q", name, value)
	}
	return u, nil
}

// positiveInt reads a count. A count of zero or less would leave the service
// doing nothing, so it is refused rather than defaulted.
func positiveInt(name, value string) (int, error) {
	count, err := strconv.Atoi(value)
	if err != nil || count < 1 {
		return 0, fmt.Errorf("%s must be a positive number, got %q", name, value)
	}
	return count, nil
}
