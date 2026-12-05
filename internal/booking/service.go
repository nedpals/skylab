package booking

import (
	"context"
	"encoding/json"
	"log/slog"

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

	event := NewRideRequestedEvent(ride)
	eventMarshalled, err := json.Marshal(event)
	if err != nil {
		return nil, err
	}

	if err := service.producer.Publish(ctx, TopicRideRequested, ride.ID.String(), eventMarshalled); err != nil {
		slog.Error("failed to publish event", "error", err)
	} else {
		slog.Info("event published", "event_id", event.EventID)
	}

	return ride, nil
}

func (service *Service) GetByID(ctx context.Context, id string) (*Ride, error) {
	return service.bookingRepo.GetByID(ctx, id)
}
