package v1

import (
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/nedpals/skylab/internal/booking"
	"github.com/nedpals/skylab/internal/driver"
	"github.com/nedpals/skylab/internal/kafka"
)

func NewRouter(bookingService *booking.Service, driverService *driver.Service, producer *kafka.EventProducer) http.Handler {
	bookingHandler := NewBookingHandler(bookingService, producer)
	driverHandler := NewDriverHandler(driverService)

	mux := chi.NewRouter()
	mux.Handle("/booking", bookingHandler)
	mux.Handle("/drivers", driverHandler)
	return mux
}
