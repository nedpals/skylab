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

	// check latest ride status
	var latestRideStatus booking.RideStatus
	if err := tx.GetContext(ctx, &latestRideStatus, "SELECT status FROM rides WHERE id = $1 FOR UPDATE", rideId); err != nil {
		tx.Rollback()
		if errors.Is(err, sql.ErrNoRows) {
			return ErrInvalidRide
		}
		return fmt.Errorf("try allocate: %w", err)
	}

	if latestRideStatus != booking.StatusPending {
		tx.Rollback()
		return ErrInvalidRide
	}

	// lets try to reserve a driver first
	res, err := tx.ExecContext(ctx, "UPDATE driver SET status = $1 WHERE id = $2 AND status = $3", driver.StatusReserved, driverId, driver.StatusAvailable)
	if err != nil {
		tx.Rollback()
		return fmt.Errorf("try allocate: %w", err)
	}

	rowsAffected, err := res.RowsAffected()
	if err != nil {
		tx.Rollback()
		return fmt.Errorf("try allocate: %w", err)
	}

	if rowsAffected == 0 {
		tx.Rollback()
		return ErrNotReserved
	}

	if _, err := tx.ExecContext(ctx, "UPDATE rides SET driver_id = $1, status = $2 WHERE id = $3 AND status = $4", driverId, booking.StatusMatched, rideId, booking.StatusPending); err != nil {
		tx.Rollback()
		return fmt.Errorf("try allocate: %w", err)
	}

	return tx.Commit()
}
