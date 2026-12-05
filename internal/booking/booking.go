package booking

import (
	"database/sql"
	"errors"
	"time"

	"github.com/google/uuid"
)

var ErrNotFound = errors.New("booking not found")

type RideStatus string

const (
	StatusPending    RideStatus = "pending"
	StatusMatched    RideStatus = "matched"
	StatusUnmatched  RideStatus = "unmatched"
	StatusInProgress RideStatus = "in_progress"
	StatusCompleted  RideStatus = "completed"
	StatusCancelled  RideStatus = "cancelled"
)

type Ride struct {
	ID              uuid.UUID           `db:"id" json:"id"`
	DriverID        sql.Null[uuid.UUID] `db:"driver_id" json:"driver_id"`
	PickupLatitude  float64             `db:"pickup_lat" json:"pickup_lat"`
	PickupLongitude float64             `db:"pickup_lng" json:"pickup_lng"`
	Status          RideStatus          `db:"status" json:"status"`
	CreatedAt       *time.Time          `db:"created_at" json:"created_at"`
	UpdatedAt       *time.Time          `db:"updated_at" json:"updated_at"`
}
