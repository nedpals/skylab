package outbox

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/nedpals/skylab/internal/kafka"
)

type OutboxEntry struct {
	ID            uuid.UUID       `db:"id"`
	AggregateType string          `db:"aggregate_type"`
	AggregateID   string          `db:"aggregate_id"`
	EventType     string          `db:"event_type"`
	Payload       json.RawMessage `db:"payload"`
	CreatedAt     time.Time       `db:"created_at"`
	PublishedAt   *time.Time      `db:"published_at"`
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
