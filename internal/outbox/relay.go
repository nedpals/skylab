package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nedpals/skylab/internal/kafka"
	"github.com/nedpals/skylab/internal/postgres"
)

type Relay struct {
	producer *kafka.EventProducer
	repo     *Repository
}

func NewRelay(repo *Repository, producer *kafka.EventProducer) *Relay {
	return &Relay{
		producer: producer,
		repo:     repo,
	}
}

const DefaultRelayDelayMs = 250 * time.Millisecond

func (r *Relay) Run(ctx context.Context) error {
	delay := DefaultRelayDelayMs

	for ctx.Err() == nil {
		events, err := r.repo.FindUnpublished(ctx)
		if err != nil {
			return err
		}

		if len(events) == 0 {
			if err := wait(ctx, delay); err != nil {
				delay = min(delay*2, 2*time.Second)
				return err
			}

			continue
		}

		// reset if no events found
		delay = DefaultRelayDelayMs

		for _, unpublishedEvent := range events {
			eventMarshalled, err := unpublishedEvent.Payload.MarshalJSON()
			if err != nil {
				slog.Error("failed to marshal event payload", "error", err)
				continue
			}

			key := fmt.Sprintf("%s:%s", unpublishedEvent.AggregateType, unpublishedEvent.AggregateID)

			if err := r.producer.Publish(
				ctx, kafka.Topic(unpublishedEvent.EventType), key,
				unpublishedEvent.ID.String(), eventMarshalled,
			); err != nil {
				// Leave unpublished
				slog.Error("failed to publish event", "error", err)
				continue
			} else {
				slog.Info("event published", "event_id", unpublishedEvent.ID.String())
			}

			if err := r.markPublishedWithRetry(ctx, unpublishedEvent.ID.String()); err != nil {
				return err
			}
		}
	}

	return nil
}

func wait(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Relay) markPublishedWithRetry(ctx context.Context, eventId string) error {
	delay := 100 * time.Millisecond

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		attemptCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := r.repo.MarkPublished(attemptCtx, eventId)
		timedOut := errors.Is(attemptCtx.Err(), context.DeadlineExceeded)
		cancel()

		if err == nil {
			return nil
		}

		if err := ctx.Err(); err != nil {
			return err
		}

		if !timedOut && !postgres.IsTransientError(err) {
			return fmt.Errorf("mark event %s published: %w", eventId, err)
		}

		slog.Warn("retrying outbox update", "event_id", eventId, "delay", delay, "error", err)
		if err := wait(ctx, delay); err != nil {
			return err
		}

		// exponential backoff
		delay = min(delay*2, 2*time.Second)
	}
}
