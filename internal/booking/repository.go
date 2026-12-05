package booking

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/jmoiron/sqlx"
)

type Repository struct {
	db *sqlx.DB
}

func NewRepository(db *sqlx.DB) *Repository {
	return &Repository{
		db: db,
	}
}

func (r *Repository) Create(ctx context.Context, pickupLat, pickupLng float64) (*Ride, error) {
	var ride Ride

	err := r.db.GetContext(ctx, &ride, `
		INSERT INTO rides (pickup_lat, pickup_lng, status)
		VALUES ($1, $2, $3)
		RETURNING id, driver_id, pickup_lat, pickup_lng, status, created_at, updated_at
	`, pickupLat, pickupLng, StatusPending)
	if err != nil {
		return nil, fmt.Errorf("create booking: %w", err)
	}

	return &ride, nil
}

func (r *Repository) GetByID(ctx context.Context, id string) (*Ride, error) {
	var ride Ride

	err := r.db.GetContext(ctx, &ride, "SELECT id, driver_id, pickup_lat, pickup_lng, status, created_at, updated_at FROM rides WHERE id = $1", id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("booking get by id: %w", err)
	}

	return &ride, err
}

func (r *Repository) updateStatus(ctx context.Context, id string, newStatus RideStatus, possibleStatuses []RideStatus) error {
	_, err := r.db.ExecContext(ctx, "UPDATE rides SET status = $1, updated_at = NOW() WHERE id = $2 AND status IN $3", newStatus, id, possibleStatuses)
	if err != nil {
		return err
	}
	return nil
}

func (r *Repository) TryMarkUnmatched(ctx context.Context, id string) error {
	return r.updateStatus(ctx, id, StatusUnmatched, []RideStatus{StatusPending})
}
