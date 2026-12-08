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

	// TODO: move event ID checking outside this handler so that other handlers can benefit from it
	if len(record.Headers) > 0 && record.Headers[0].Key == "event_id" {
		if gotEventID, err := uuid.ParseBytes(record.Headers[0].Value); err != nil || gotEventID == uuid.Nil {
			return kafka.ErrInvalidEvent
		}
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
