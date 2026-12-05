package driver

import (
	"time"

	"github.com/google/uuid"
)

type DriverStatus string

const (
	StatusOffline   DriverStatus = "offline"
	StatusAvailable DriverStatus = "available"
	StatusReserved  DriverStatus = "reserved"
	StatusOntrip    DriverStatus = "on_trip"
	StatusOffered   DriverStatus = "offered"
	StatusEnroute   DriverStatus = "en_route"
	StatusArrived   DriverStatus = "arrived"
	StatusOnbreak   DriverStatus = "on_break"
	StatusSuspended DriverStatus = "suspended"
)

type Driver struct {
	ID        uuid.UUID    `db:"id" json:"id"`
	Name      string       `db:"name" json:"name"`
	Status    DriverStatus `db:"status,omitempty" json:"status"`
	CreatedAt *time.Time   `db:"created_at" json:"created_at"`
	UpdatedAt *time.Time   `db:"updated_at" json:"updated_at"`
}

type DriverLocation struct {
	ID        string  `json:"id"`
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
}
