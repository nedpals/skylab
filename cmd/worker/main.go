package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/nedpals/skylab/internal/allocation"
	"github.com/nedpals/skylab/internal/booking"
	"github.com/nedpals/skylab/internal/config"
	"github.com/nedpals/skylab/internal/driver"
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
		kgo.ConsumerGroup("allocation-workers"),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
	)
	if err != nil {
		return err
	}
	defer kafkaClient.Close()

	locationStore := driver.NewLocationStore(redisClient)
	consumer := kafka.NewEventConsumer(kafkaClient)
	consumer.Middlware(outbox.ValidateEventID)

	// repositories
	allocationRepo := allocation.NewRepository(db)
	bookingRepo := booking.NewRepository(db)

	// services
	allocationService := allocation.NewService(allocationRepo, bookingRepo, locationStore)

	handler := allocation.NewHandler(allocationService)
	consumer.Handle(booking.TopicRideRequested, handler.HandleRideRequested)

	return consumer.Run(ctx)
}
