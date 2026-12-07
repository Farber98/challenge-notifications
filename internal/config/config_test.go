package config_test

import (
	"strings"
	"testing"

	"github.com/Farber98/challenge-notifications/internal/config"
)

func TestLoadReadsTheEnvironment(t *testing.T) {
	setEnv(t)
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
	setEnv(t)
	t.Setenv("DATABASE_URL", "")

	_, err := config.Load()
	if err == nil {
		t.Fatal("Load() = nil error, want one when DATABASE_URL is unset")
	}
	if !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Errorf("Load() = %v, want the error to name DATABASE_URL", err)
	}
}

func TestLoadDefaultsTheListenAddress(t *testing.T) {
	setEnv(t)

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() = %v, want no error", err)
	}
	if cfg.ListenAddr != ":8080" {
		t.Errorf("ListenAddr = %q, want the default", cfg.ListenAddr)
	}
}

func TestLoadReadsTheGatewayURLTheWorkerCountAndTheBatch(t *testing.T) {
	setEnv(t)
	t.Setenv("GATEWAY_URL", "http://gateway:9000")
	t.Setenv("DELIVERY_WORKERS", "16")
	t.Setenv("DELIVERY_BATCH", "64")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() = %v, want no error", err)
	}
	if cfg.GatewayURL != "http://gateway:9000" {
		t.Errorf("GatewayURL = %q, want the value from the environment", cfg.GatewayURL)
	}
	if cfg.DeliveryWorkers != 16 {
		t.Errorf("DeliveryWorkers = %d, want the value from the environment", cfg.DeliveryWorkers)
	}
	if cfg.DeliveryBatch != 64 {
		t.Errorf("DeliveryBatch = %d, want the value from the environment", cfg.DeliveryBatch)
	}
}

func TestLoadDefaultsTheGatewayURLTheWorkerCountAndTheBatch(t *testing.T) {
	setEnv(t)

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() = %v, want no error", err)
	}
	if cfg.GatewayURL != "http://localhost:9000" {
		t.Errorf("GatewayURL = %q, want the default", cfg.GatewayURL)
	}
	if cfg.DeliveryWorkers != 128 {
		t.Errorf("DeliveryWorkers = %d, want the default", cfg.DeliveryWorkers)
	}
	if cfg.DeliveryBatch != 16 {
		t.Errorf("DeliveryBatch = %d, want the default", cfg.DeliveryBatch)
	}
}

func TestLoadRefusesAGatewayURLThatIsNotAnAbsoluteHTTPURL(t *testing.T) {
	for _, value := range []string{"://x", "localhost:9000", "http://", "ftp://host", "not a url"} {
		t.Run("GATEWAY_URL="+value, func(t *testing.T) {
			setEnv(t)
			t.Setenv("GATEWAY_URL", value)

			_, err := config.Load()
			if err == nil {
				t.Fatalf("Load() = nil error, want one when GATEWAY_URL is %q", value)
			}
			if !strings.Contains(err.Error(), "GATEWAY_URL") {
				t.Errorf("Load() = %v, want the error to name GATEWAY_URL", err)
			}
		})
	}
}

func TestLoadRefusesACountThatIsNotAPositiveNumber(t *testing.T) {
	for _, name := range []string{"DELIVERY_WORKERS", "DELIVERY_BATCH"} {
		for _, value := range []string{"many", "0"} {
			t.Run(name+"="+value, func(t *testing.T) {
				setEnv(t)
				t.Setenv(name, value)

				_, err := config.Load()
				if err == nil {
					t.Fatalf("Load() = nil error, want one when %s is %q", name, value)
				}
				if !strings.Contains(err.Error(), name) {
					t.Errorf("Load() = %v, want the error to name %s", err, name)
				}
			})
		}
	}
}

// setEnv clears the environment the config reads, so a test does not inherit
// a broken value from the shell.
func setEnv(t *testing.T) {
	t.Helper()
	t.Setenv("DATABASE_URL", "postgres://teton:teton@localhost:5432/teton")
	t.Setenv("LISTEN_ADDR", "")
	t.Setenv("GATEWAY_URL", "")
	t.Setenv("DELIVERY_WORKERS", "")
	t.Setenv("DELIVERY_BATCH", "")
}
