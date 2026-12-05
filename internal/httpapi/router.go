package httpapi

import (
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/nedpals/skylab/internal/booking"
	"github.com/nedpals/skylab/internal/driver"
	apiv1 "github.com/nedpals/skylab/internal/httpapi/v1"
	"github.com/nedpals/skylab/internal/kafka"
)

func NewRouter(bookingService *booking.Service, driverService *driver.Service, producer *kafka.EventProducer) http.Handler {
	mux := chi.NewMux()
	mux.Use(middleware.RequestID)
	mux.Use(middleware.Logger)

	mux.Handle("/api/v1", apiv1.NewRouter(bookingService, driverService, producer))
	mux.Get("/healthz", healthzHandler)

	return mux
}

func healthzHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text-plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}
