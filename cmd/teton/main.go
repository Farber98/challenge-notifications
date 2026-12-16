// Command teton runs the notification service.
//
// The wiring lives here and nowhere else.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/Farber98/challenge-notifications/internal/config"
	"github.com/Farber98/challenge-notifications/internal/delivery"
	"github.com/Farber98/challenge-notifications/internal/deviceregistry"
	"github.com/Farber98/challenge-notifications/internal/gateway"
	"github.com/Farber98/challenge-notifications/internal/httpapi"
	"github.com/Farber98/challenge-notifications/internal/ingestion"
	"github.com/Farber98/challenge-notifications/internal/observability"
	"github.com/Farber98/challenge-notifications/internal/store"
)

// The service runs in UTC, so the log lines carry it and nothing has to
// convert them.
func init() {
	time.Local = time.UTC
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	if err := run(logger); err != nil {
		logger.Error("the service stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Two pools over the same database, one per path. The ingest path
	// answers inside a deadline, so it must not wait behind the delivery
	// path's claims for a connection.
	ingestDB, err := store.Connect(ctx, cfg.DatabaseURL, cfg.IngestPoolSize)
	if err != nil {
		return err
	}
	defer ingestDB.Close()

	deliveryDB, err := store.ConnectDelivery(ctx, cfg.DatabaseURL, cfg.DeliveryPoolSize)
	if err != nil {
		return err
	}
	defer deliveryDB.Close()

	// The migration runs before any path touches the tables.
	if err := store.Migrate(ctx, ingestDB); err != nil {
		return err
	}

	ingestStore := store.New(ingestDB)
	deliveryStore := store.New(deliveryDB)

	// The metrics are one registry, and the client brings the runtime and
	// the pool collectors with it.
	metrics := observability.New(ingestDB, deliveryDB, logger)

	devices := deviceregistry.New(ingestStore, logger)
	events := ingestion.New(ingestStore, metrics, logger)
	// The provider calls back on the base the operator gave us, and the
	// path of the endpoint is the surface's own.
	callbackURL := cfg.CallbackURL + httpapi.ConfirmPath
	client := gateway.New(gateway.Options{
		BaseURL:     cfg.GatewayURL,
		Timeout:     gateway.Timeout,
		CallbackURL: callbackURL,
	})
	deliveries := delivery.New(deliveryStore, client, metrics, cfg.DeliveryWorkers, cfg.DeliveryBatch, logger)

	// The rows a crash left open are read before the workers claim, so a
	// row a live worker holds is never taken for one. They are resolved
	// beside the workers, because the wait for the provider's log must not
	// keep the service dark.
	open, err := deliveries.Open(ctx)
	if err != nil {
		return err
	}

	// The workers and the recovery stop before the pool closes, so a push
	// in flight still records its outcome. The defer order is what says so:
	// this block comes after the pool's.
	workerCtx, stopWorkers := context.WithCancel(ctx)
	var workers sync.WaitGroup
	workers.Go(func() { deliveries.Run(workerCtx) })
	workers.Go(func() {
		err := deliveries.Recover(workerCtx, open, gateway.Window)
		// The recovery stops when the service is asked to stop, and the rows
		// it holds wait for the next start. That is not a failure.
		if err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("resolving the deliveries a crash left open", "error", err)
		}
	})
	// The depth of the queue is read on the ingest pool: it is the pool with
	// the headroom, and the delivery pool is busy with the claims exactly
	// when a backlog is real. It stops with the workers.
	workers.Go(func() { metrics.SampleQueue(workerCtx, ingestStore, observability.SampleInterval) })
	defer func() {
		stopWorkers()
		workers.Wait()
	}()

	// The trace reads on the ingest pool, the pool the notify path uses.
	server := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           httpapi.New(devices, events, deliveries, ingestStore, metrics, logger).Handler(),
		ReadTimeout:       15 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	// Bind before the log line, so the line is true when it is printed and a
	// failed bind exits instead of pretending to run.
	listener, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return err
	}
	// The callback URL is named here because the provider has to reach it:
	// a base that points somewhere else loses every confirmation, and
	// nothing else says so. The pool sizes are named here because an
	// operator who has to lower them sees the demand at startup rather
	// than a connection error under load. The worker count and the batch
	// are named because they set the ceiling on the pushes in flight, and
	// the gauge that counts them has no denominator without them.
	logger.Info("listening", "addr", cfg.ListenAddr, "callback", callbackURL,
		"ingest_pool", cfg.IngestPoolSize, "delivery_pool", cfg.DeliveryPoolSize,
		"workers", cfg.DeliveryWorkers, "batch", cfg.DeliveryBatch)

	failed := serve(ctx, server, listener)

	logger.Info("shutting down")
	// While the handler is installed, a signal only cancels the context.
	// Releasing it makes a second signal end the process.
	stop()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// The shutdown error joins the serve error, so a stop that did not
	// finish is not reported as a clean stop.
	return errors.Join(failed, server.Shutdown(shutdown))
}

// serve runs the server until the context ends or the server dies. It
// returns the error the server died with, so a dead server exits non-zero.
func serve(ctx context.Context, server *http.Server, listener net.Listener) error {
	serveErr := make(chan error, 1)
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
		}
	}()

	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
		return nil
	}
}
