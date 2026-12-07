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
	"net/url"
	"os"
	"strconv"
)

// Config holds the values an operator can change.
type Config struct {
	DatabaseURL     string
	ListenAddr      string
	GatewayURL      string
	DeliveryWorkers int
	DeliveryBatch   int
}

// Load reads the environment.
func Load() (Config, error) {
	cfg := Config{
		DatabaseURL: os.Getenv("DATABASE_URL"),
		ListenAddr:  cmp.Or(os.Getenv("LISTEN_ADDR"), ":8080"),
		GatewayURL:  cmp.Or(os.Getenv("GATEWAY_URL"), "http://localhost:9000"),
	}

	workers, err := positiveInt("DELIVERY_WORKERS", cmp.Or(os.Getenv("DELIVERY_WORKERS"), "128"))
	if err != nil {
		return Config{}, err
	}
	cfg.DeliveryWorkers = workers

	batch, err := positiveInt("DELIVERY_BATCH", cmp.Or(os.Getenv("DELIVERY_BATCH"), "16"))
	if err != nil {
		return Config{}, err
	}
	cfg.DeliveryBatch = batch

	u, err := url.Parse(cfg.GatewayURL)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return Config{}, fmt.Errorf("GATEWAY_URL must be an absolute http URL, got %q", cfg.GatewayURL)
	}

	if cfg.DatabaseURL == "" {
		return Config{}, errors.New("DATABASE_URL is required")
	}
	return cfg, nil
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
