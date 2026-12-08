package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jmoiron/sqlx"
	"github.com/nedpals/skylab/internal/kafka"
)

var ErrEventNotCreated = errors.New("event not created")
var ErrEventNotUpdated = errors.New("event not updated")

type Repository struct {
	db *sqlx.DB
}

func NewRepository(db *sqlx.DB) *Repository {
	return &Repository{
		db: db,
	}
}

func (r *Repository) Add(ctx context.Context, tx sqlx.ExtContext, aggregateGroup string, aggregateId string, eventType kafka.Topic, payload any) error {
	marshalled, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("create outbox entry: %w", err)
	}

	res, err := tx.ExecContext(ctx, "INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload) VALUES ($1, $2, $3, $4)", aggregateGroup, aggregateId, eventType, marshalled)
	if err != nil {
		return fmt.Errorf("create outbox entry: %w", err)
	}

	rows, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("create outbox entry: %w", err)
	}

	if rows == 0 {
		return ErrEventNotCreated
	}

	return nil
}

func (r *Repository) MarkPublished(ctx context.Context, id string) error {
	res, err := r.db.ExecContext(ctx, "UPDATE outbox_events SET published_at = COALESCE(published_at, NOW()) WHERE id = $1", id)
	if err != nil {
		return fmt.Errorf("outbox marked published: %w", err)
	}

	rows, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("outbox marked published: %w", err)
	}

	if rows == 0 {
		return ErrEventNotUpdated
	}

	return nil
}

func (r *Repository) FindUnpublished(ctx context.Context) ([]OutboxEntry, error) {
	events := []OutboxEntry{}

	if err := r.db.SelectContext(ctx, &events, `
SELECT id, aggregate_id, aggregate_type, event_type, payload, created_at, published_at
FROM outbox_events WHERE published_at IS NULL
ORDER BY created_at LIMIT 100
`); err != nil {
		return make([]OutboxEntry, 0), err
	}

	return events, nil
}
