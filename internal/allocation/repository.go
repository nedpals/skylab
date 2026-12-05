package allocation

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/jmoiron/sqlx"
	"github.com/nedpals/skylab/internal/booking"
	"github.com/nedpals/skylab/internal/driver"
)

type Repository struct {
	db *sqlx.DB
}

func NewRepository(db *sqlx.DB) *Repository {
	return &Repository{
		db: db,
	}
}

func (r *Repository) TryAllocate(ctx context.Context, rideId, driverId string) error {
	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// check latest ride status
	var latestRideStatus booking.RideStatus
	if err := tx.GetContext(ctx, &latestRideStatus, "SELECT status FROM rides WHERE id = $1 FOR UPDATE", rideId); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrInvalidRide
		}
		return fmt.Errorf("try allocate: %w", err)
	}

	if latestRideStatus != booking.StatusPending {
		return ErrInvalidRide
	}

	// lets try to reserve a driver first
	res, err := tx.ExecContext(ctx, "UPDATE drivers SET status = $1, updated_at = NOW() WHERE id = $2 AND status = $3", driver.StatusReserved, driverId, driver.StatusAvailable)
	if err != nil {
		return fmt.Errorf("try allocate: %w", err)
	}

	rowsAffected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("try allocate: %w", err)
	}

	if rowsAffected == 0 {
		return ErrNotReserved
	}

	if _, err := tx.ExecContext(ctx, "UPDATE rides SET driver_id = $1, status = $2, updated_at = NOW() WHERE id = $3 AND status = $4", driverId, booking.StatusMatched, rideId, booking.StatusPending); err != nil {
		return fmt.Errorf("try allocate: %w", err)
	}

	return tx.Commit()
}
