package v1

import (
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/nedpals/skylab/internal/booking"
	"github.com/nedpals/skylab/internal/httpapi/bodyparse"
	"github.com/nedpals/skylab/internal/httpapi/respond"
)

type CreateRideRequest struct {
	DriverID        string  `json:"driver_id"`
	PickupLatitude  float64 `json:"pickup_lat"`
	PickupLongitude float64 `json:"pickup_lng"`
}

type CreateRideResponse struct {
	respond.MessageResponse
	RideID string `json:"ride_id"`
}

type BookingHandler struct {
	bookingService *booking.Service
}

func NewBookingHandler(bookingService *booking.Service) http.Handler {
	r := chi.NewRouter()
	handler := &BookingHandler{
		bookingService: bookingService,
	}

	r.Post("/", handler.Create)
	r.Get("/{id}", handler.GetByID)
	return r
}

func (handler *BookingHandler) Create(w http.ResponseWriter, req *http.Request) {
	body, err := bodyparse.ToStruct[CreateRideRequest](req)
	if err != nil {
		respond.Status(w, http.StatusBadRequest)
		return
	}

	ride, err := handler.bookingService.Create(req.Context(), body.DriverID, body.PickupLatitude, body.PickupLongitude)
	if err != nil {
		respond.Error(w, err)
		return
	}

	respond.JSON(w, http.StatusOK, CreateRideResponse{
		MessageResponse: respond.MessageResponse{Message: "ride created succesfully"},
		RideID:          ride.ID.String(),
	})
}

func (handler *BookingHandler) GetByID(w http.ResponseWriter, req *http.Request) {
	rideId := chi.URLParam(req, "id")

	ride, err := handler.bookingService.GetByID(req.Context(), rideId)
	if err != nil {
		// TODO: should be a "middleware"
		if errors.Is(err, booking.ErrNotFound) {
			respond.Status(w, http.StatusNotFound)
			return
		}

		respond.Error(w, err)
		return
	}

	respond.JSON(w, http.StatusOK, ride)
}
