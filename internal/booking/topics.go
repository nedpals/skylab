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
	EventID uuid.UUID `json:"event_id"`
	Ride
}

func NewRideRequestedEvent(ride *Ride) RideRequestedEvent {
	return RideRequestedEvent{
		EventID: uuid.New(),
		Ride:    *ride,
	}
}
