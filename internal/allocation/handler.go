package allocation

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/nedpals/skylab/internal/booking"
	"github.com/nedpals/skylab/internal/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Handler struct {
	service *Service
}

func NewHandler(service *Service) *Handler {
	return &Handler{service: service}
}

func (h *Handler) HandleRideRequested(ctx context.Context, record *kgo.Record) error {
	var event booking.RideRequestedEvent

	// decode body first to the event struct
	if err := json.Unmarshal(record.Value, &event); err != nil {
		// avoid poison message and move on
		return kafka.ErrInvalidEvent
	}

	// validate if event is valid
	if event.EventID == uuid.Nil {
		return kafka.ErrInvalidEvent
	}

	if event.RideID == uuid.Nil {
		return kafka.ErrInvalidEvent
	}

	// run allocation service (look for drivers)
	if err := h.service.FindAndAllocate(ctx, event.RideID.String()); err != nil {
		if errors.Is(err, ErrInvalidRide) {
			// commit and move on
			return kafka.ErrInvalidEvent
		}

		return err
	}

	return nil
}
