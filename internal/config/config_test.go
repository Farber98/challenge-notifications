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

// The two pools have their own ceilings, and each comes from the
// environment.
func TestLoadReadsThePoolSizes(t *testing.T) {
	setEnv(t)
	t.Setenv("INGEST_POOL_SIZE", "48")
	t.Setenv("DELIVERY_POOL_SIZE", "24")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() = %v, want no error", err)
	}
	if cfg.IngestPoolSize != 48 {
		t.Errorf("IngestPoolSize = %d, want the value from the environment", cfg.IngestPoolSize)
	}
	if cfg.DeliveryPoolSize != 24 {
		t.Errorf("DeliveryPoolSize = %d, want the value from the environment", cfg.DeliveryPoolSize)
	}
}

// The two pools have a ceiling of their own when nobody names one.
func TestLoadDefaultsThePoolSizes(t *testing.T) {
	setEnv(t)

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() = %v, want no error", err)
	}
	if cfg.IngestPoolSize != 32 {
		t.Errorf("IngestPoolSize = %d, want the default", cfg.IngestPoolSize)
	}
	if cfg.DeliveryPoolSize != 32 {
		t.Errorf("DeliveryPoolSize = %d, want the default", cfg.DeliveryPoolSize)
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
	for _, name := range []string{"DELIVERY_WORKERS", "DELIVERY_BATCH", "INGEST_POOL_SIZE", "DELIVERY_POOL_SIZE"} {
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

// The callback URL comes from the environment, without a trailing slash: the
// path of the endpoint is joined to it.
func TestLoadReadsTheCallbackURL(t *testing.T) {
	setEnv(t)
	t.Setenv("CALLBACK_URL", "http://service:8080/")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() = %v, want no error", err)
	}
	if cfg.CallbackURL != "http://service:8080" {
		t.Errorf("CallbackURL = %q, want the value from the environment", cfg.CallbackURL)
	}
}

// The callback URL's default is localhost on the port the service listens
// on, so the two cannot drift apart.
func TestLoadDefaultsTheCallbackURLToTheListenPort(t *testing.T) {
	for _, c := range []struct{ listen, want string }{
		{":8080", "http://localhost:8080"},
		{"0.0.0.0:9091", "http://localhost:9091"},
		{"localhost", "http://localhost:8080"},
	} {
		t.Run(c.listen, func(t *testing.T) {
			setEnv(t)
			t.Setenv("LISTEN_ADDR", c.listen)

			cfg, err := config.Load()
			if err != nil {
				t.Fatalf("Load() = %v, want no error", err)
			}
			if cfg.CallbackURL != c.want {
				t.Errorf("CallbackURL = %q, want %q", cfg.CallbackURL, c.want)
			}
		})
	}
}

// A callback URL that is not an absolute http URL, or that carries a path, a
// query or a fragment of its own, is refused.
func TestLoadRefusesACallbackURLThatIsNotAnAbsoluteHTTPURL(t *testing.T) {
	for _, value := range []string{
		"://x", "localhost:8080", "http://", "ftp://host", "not a url",
		"http://host/api", "http://host?token=1", "http://host#top",
	} {
		t.Run("CALLBACK_URL="+value, func(t *testing.T) {
			setEnv(t)
			t.Setenv("CALLBACK_URL", value)

			_, err := config.Load()
			if err == nil {
				t.Fatalf("Load() = nil error, want one when CALLBACK_URL is %q", value)
			}
			if !strings.Contains(err.Error(), "CALLBACK_URL") {
				t.Errorf("Load() = %v, want the error to name CALLBACK_URL", err)
			}
		})
	}
}

// setEnv clears the environment the config reads, so a test does not inherit
// a broken value from the shell.
func setEnv(t *testing.T) {
	t.Helper()
	t.Setenv("DATABASE_URL", "postgres://teton:teton@localhost:5432/teton")
	t.Setenv("LISTEN_ADDR", "")
	t.Setenv("GATEWAY_URL", "")
	t.Setenv("CALLBACK_URL", "")
	t.Setenv("DELIVERY_WORKERS", "")
	t.Setenv("DELIVERY_BATCH", "")
	t.Setenv("INGEST_POOL_SIZE", "")
	t.Setenv("DELIVERY_POOL_SIZE", "")
}
