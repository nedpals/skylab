package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/nedpals/skylab/internal/config"
	"github.com/nedpals/skylab/internal/kafka"
	"github.com/nedpals/skylab/internal/outbox"
	"github.com/nedpals/skylab/internal/postgres"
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

	kafkaClient, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.KafkaBrokers...),
	)
	if err != nil {
		return err
	}
	defer kafkaClient.Close()

	producer := kafka.NewEventProducer(kafkaClient)

	// outbox
	repo := outbox.NewRepository(db)
	relay := outbox.NewRelay(repo, producer)

	return relay.Run(ctx)
}
