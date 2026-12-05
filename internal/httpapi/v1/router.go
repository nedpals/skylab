package v1

import (
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/nedpals/skylab/internal/booking"
	"github.com/nedpals/skylab/internal/driver"
)

func NewRouter(bookingService *booking.Service, driverService *driver.Service) http.Handler {
	bookingHandler := NewBookingHandler(bookingService)
	driverHandler := NewDriverHandler(driverService)

	mux := chi.NewRouter()
	mux.Handle("/rides", bookingHandler)
	mux.Handle("/drivers", driverHandler)
	return mux
}
