package v1

import (
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/nedpals/skylab/internal/driver"
	"github.com/nedpals/skylab/internal/httpapi/bodyparse"
	"github.com/nedpals/skylab/internal/httpapi/respond"
)

type CreateDriverRequest struct {
	Name string `json:"name"`
}

type UpdateDriverLocationRequest struct {
	Latitude  float64 `json:"lat"`
	Longitude float64 `json:"lng"`
}

type DriverHandler struct {
	driverService *driver.Service
}

func NewDriverHandler(driverService *driver.Service) http.Handler {
	r := chi.NewRouter()
	handler := &DriverHandler{
		driverService: driverService,
	}

	r.Get("/", handler.List)
	r.Post("/", handler.Create)
	r.Patch("/{id}/location", handler.UpdateLocation)
	return r
}

func (handler *DriverHandler) List(w http.ResponseWriter, req *http.Request) {
	drivers, err := handler.driverService.List(req.Context())
	if err != nil {
		respond.Error(w, err)
		return
	}

	respond.Paginate(w, http.StatusOK, drivers)
}

func (handler *DriverHandler) Create(w http.ResponseWriter, req *http.Request) {
	body, err := bodyparse.ToStruct[CreateDriverRequest](req)
	if err != nil {
		respond.Status(w, http.StatusBadRequest)
		return
	}

	if _, err := handler.driverService.Create(req.Context(), body.Name); err != nil {
		respond.Error(w, err)
		return
	}

	respond.Message(w, http.StatusCreated, "driver created successfully")
}

func (handler *DriverHandler) GetLocation(w http.ResponseWriter, req *http.Request) {
	driverId := chi.URLParam(req, "id")
	pos, err := handler.driverService.GetLocationByID(req.Context(), driverId)
	if err != nil {
		// should be a "middleware"
		if errors.Is(err, driver.ErrNotFound) {
			respond.Message(w, http.StatusNotFound, "driver not found")
			return
		}

		respond.Error(w, err)
		return
	}

	respond.JSON(w, http.StatusOK, pos)
}

func (handler *DriverHandler) UpdateLocation(w http.ResponseWriter, req *http.Request) {
	driverId := chi.URLParam(req, "id")
	updateLocPayload, err := bodyparse.ToStruct[UpdateDriverLocationRequest](req)
	if err != nil {
		respond.Status(w, http.StatusBadRequest)
		return
	}

	if err := handler.driverService.UpdateLocation(req.Context(), driverId, updateLocPayload.Latitude, updateLocPayload.Longitude); err != nil {
		respond.Error(w, err)
		return
	}

	respond.Message(w, http.StatusOK, "driver location updated successfully")
}
