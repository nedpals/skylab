package booking

import (
	"context"
	"encoding/json"

	"github.com/nedpals/skylab/internal/geo"
	"github.com/nedpals/skylab/internal/kafka"
)

type Service struct {
	bookingRepo *Repository
	producer    *kafka.EventProducer
}

func NewService(bookingRepo *Repository, producer *kafka.EventProducer) *Service {
	return &Service{
		bookingRepo: bookingRepo,
		producer:    producer,
	}
}

func (service *Service) Create(ctx context.Context, pickupLat, pickupLng float64) (*Ride, error) {
	if !geo.CoordsIsValid(pickupLat, pickupLng) {
		return nil, geo.ErrInvalidLocation
	}

	ride, err := service.bookingRepo.Create(ctx, pickupLat, pickupLng)
	if err != nil {
		return nil, err
	}

	// TODO: i guess we dont want to ruin the creation of rides because
	// the kafka event wasnt published successfully?
	if rideMarshalled, err := json.Marshal(NewRideRequestedEvent(ride)); err == nil {
		if err := service.producer.Publish(ctx, TopicRideRequested, ride.ID.String(), rideMarshalled); err == nil {
			// TODO: ignore?
		}
	}

	return ride, nil
}

func (service *Service) GetByID(ctx context.Context, id string) (*Ride, error) {
	return service.bookingRepo.GetByID(ctx, id)
}
