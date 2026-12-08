package booking

import (
	"context"
	"fmt"

	"github.com/jmoiron/sqlx"
	"github.com/nedpals/skylab/internal/geo"
	"github.com/nedpals/skylab/internal/kafka"
	"github.com/nedpals/skylab/internal/outbox"
)

type Service struct {
	db          *sqlx.DB
	bookingRepo *Repository
	outboxRepo  *outbox.Repository
	producer    *kafka.EventProducer
}

func NewService(bookingRepo *Repository, outboxRepo *outbox.Repository, producer *kafka.EventProducer) *Service {
	var db *sqlx.DB

	if bookingRepo != nil {
		db = bookingRepo.db
	}

	return &Service{
		db:          db,
		bookingRepo: bookingRepo,
		outboxRepo:  outboxRepo,
		producer:    producer,
	}
}

func (service *Service) Create(ctx context.Context, pickupLat, pickupLng float64) (*Ride, error) {
	if !geo.CoordsIsValid(pickupLat, pickupLng) {
		return nil, geo.ErrInvalidLocation
	}

	tx, err := service.db.BeginTxx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create ride: %w", err)
	}
	defer tx.Rollback()

	ride, err := service.bookingRepo.Create(ctx, tx, pickupLat, pickupLng)
	if err != nil {
		return nil, err
	}

	if err := service.outboxRepo.Add(
		ctx, tx,
		"rides", ride.ID.String(),
		TopicRideRequested, NewRideRequestedEvent(ride)); err != nil {
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	return ride, nil
}

func (service *Service) GetByID(ctx context.Context, id string) (*Ride, error) {
	return service.bookingRepo.GetByID(ctx, id)
}
