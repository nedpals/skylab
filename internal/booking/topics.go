package booking

import (
	"github.com/google/uuid"
	"github.com/nedpals/skylab/internal/kafka"
)

const (
	TopicRideRequested kafka.Topic = "ride.requested"
	TopicRideMatched   kafka.Topic = "ride.matched"
	TopicRideUnmatched kafka.Topic = "ride.unmatched"
)

type RideRequestedEvent struct {
	EventID         uuid.UUID `json:"event_id"`
	RideID          uuid.UUID `json:"ride_id"`
	PickupLatitude  float64   `json:"pickup_lat"`
	PickupLongitude float64   `json:"pickup_lng"`
}

func NewRideRequestedEvent(ride *Ride) RideRequestedEvent {
	return RideRequestedEvent{
		EventID:         uuid.New(),
		RideID:          ride.ID,
		PickupLatitude:  ride.PickupLatitude,
		PickupLongitude: ride.PickupLongitude,
	}
}
