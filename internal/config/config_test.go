package config_test

import (
	"testing"

	"github.com/Farber98/challenge-notifications/internal/config"
)

func TestLoadReadsTheEnvironment(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://teton:teton@localhost:5432/teton")
	t.Setenv("LISTEN_ADDR", ":9090")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() = %v, want no error", err)
	}
	if cfg.DatabaseURL != "postgres://teton:teton@localhost:5432/teton" {
		t.Errorf("DatabaseURL = %q", cfg.DatabaseURL)
	}
	if cfg.ListenAddr != ":9090" {
		t.Errorf("ListenAddr = %q, want the value from the environment", cfg.ListenAddr)
	}
}

func TestLoadRequiresADatabaseURL(t *testing.T) {
	t.Setenv("DATABASE_URL", "")

	if _, err := config.Load(); err == nil {
		t.Error("Load() = nil error, want one when DATABASE_URL is unset")
	}
}

func TestLoadDefaultsTheListenAddress(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://teton:teton@localhost:5432/teton")
	t.Setenv("LISTEN_ADDR", "")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() = %v, want no error", err)
	}
	if cfg.ListenAddr != ":8080" {
		t.Errorf("ListenAddr = %q, want the default", cfg.ListenAddr)
	}
}
