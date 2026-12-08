package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nedpals/skylab/internal/booking"
	"github.com/nedpals/skylab/internal/config"
	"github.com/nedpals/skylab/internal/driver"
	"github.com/nedpals/skylab/internal/httpapi"
	"github.com/nedpals/skylab/internal/kafka"
	"github.com/nedpals/skylab/internal/outbox"
	"github.com/nedpals/skylab/internal/postgres"
	"github.com/nedpals/skylab/internal/redis"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	if err := run(); err != nil {
		slog.Error("application failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	// for graceful shutdown
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	cfg := config.Load()

	// postgres
	db, err := postgres.New(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()

	// redis
	redisClient, err := redis.New(cfg)
	if err != nil {
		return err
	}
	defer redisClient.Close()

	kafkaClient, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.KafkaBrokers...),
	)
	if err != nil {
		return err
	}
	defer kafkaClient.Close()

	locationStore := driver.NewLocationStore(redisClient)
	producer := kafka.NewEventProducer(kafkaClient)

	// repositories
	bookingRepo := booking.NewRepository(db)
	driverRepo := driver.NewRepository(db)

	// outbox relay
	outboxRepo := outbox.NewRepository(db)
	outboxRelay := outbox.NewRelay(outboxRepo, producer)

	// services
	bookingService := booking.NewService(bookingRepo, outboxRepo, producer)
	driverService := driver.NewService(driverRepo, locationStore)

	// handlers and router
	router := httpapi.NewRouter(
		bookingService,
		driverService,
	)

	// http server
	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)

	go outboxRelay.Run(ctx)

	go func() {
		slog.Info("API started", "addr", cfg.HTTPAddr)
		errCh <- server.ListenAndServe()
	}()

	select {
	case err := <-errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}

	case <-ctx.Done():
		// graceful shutdown within 10 seconds
		slog.Info("shutting down API")

		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		return server.Shutdown(shutdownCtx)
	}

	return nil
}
