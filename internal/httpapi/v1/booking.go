package v1

import (
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/nedpals/skylab/internal/booking"
	"github.com/nedpals/skylab/internal/kafka"
)

type BookingHandler struct {
	bookingService *booking.Service
	producer       *kafka.EventProducer
}

func NewBookingHandler(bookingService *booking.Service, producer *kafka.EventProducer) http.Handler {
	r := chi.NewRouter()
	handler := &BookingHandler{
		bookingService: bookingService,
		producer:       producer,
	}

	r.Get("/", handler.Hello)
	return r
}

func (*BookingHandler) Hello(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text-plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("hello"))
}
