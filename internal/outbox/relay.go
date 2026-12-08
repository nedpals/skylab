package outbox

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	"github.com/nedpals/skylab/internal/kafka"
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

func (r *Relay) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		events, err := r.repo.FindUnpublished(ctx)
		if err != nil {
			return err
		}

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

			if err := r.repo.MarkPublished(ctx, unpublishedEvent.ID.String()); err != nil {
				return err
			}
		}
	}

	return nil
}

func ValidateEventID(ctx context.Context, record *kafka.Record) error {
	rawEventId, isPresent := kafka.EventIDFromRecord(record)
	if !isPresent || len(rawEventId) == 0 {
		return kafka.ErrInvalidEvent
	}

	if gotEventID, err := uuid.Parse(rawEventId); err != nil || gotEventID == uuid.Nil {
		return kafka.ErrInvalidEvent
	}

	return nil
}
