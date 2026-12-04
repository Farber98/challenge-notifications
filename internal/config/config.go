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
	"os"
)

// Config holds the values an operator can change.
type Config struct {
	DatabaseURL string
	ListenAddr  string
}

// Load reads the environment.
func Load() (Config, error) {
	cfg := Config{
		DatabaseURL: os.Getenv("DATABASE_URL"),
		ListenAddr:  cmp.Or(os.Getenv("LISTEN_ADDR"), ":8080"),
	}
	if cfg.DatabaseURL == "" {
		return cfg, errors.New("DATABASE_URL is required")
	}
	return cfg, nil
}
