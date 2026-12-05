package driver

import (
	"context"
	"log/slog"
	"strings"

	"github.com/nedpals/skylab/internal/geo"
)

type Service struct {
	driverRepo *Repository
	locations  *LocationStore
}

func NewService(driverRepo *Repository, locationStore *LocationStore) *Service {
	return &Service{
		driverRepo: driverRepo,
		locations:  locationStore,
	}
}

func (service *Service) List(ctx context.Context) ([]Driver, error) {
	return service.driverRepo.List(ctx)
}

func (service *Service) GetByID(ctx context.Context, id string) (*Driver, error) {
	return service.driverRepo.GetByID(ctx, id)
}

func (service *Service) GetLocationByID(ctx context.Context, id string) (*DriverLocation, error) {
	lat, lng, err := service.locations.Get(ctx, id)
	if err != nil {
		return nil, err
	}

	return &DriverLocation{
		ID:        id,
		Latitude:  lat,
		Longitude: lng,
	}, nil
}

func (service *Service) Create(ctx context.Context, name string) (*Driver, error) {
	name = strings.TrimSpace(name)
	if len(name) == 0 {
		return nil, ErrInvalidName
	}
	return service.driverRepo.Create(ctx, name)
}

func (service *Service) UpdateLocation(ctx context.Context, id string, lat, lng float64) error {
	if !geo.CoordsIsValid(lat, lng) {
		return geo.ErrInvalidLocation
	}

	driver, err := service.driverRepo.GetByID(ctx, id)
	if err != nil {
		return err
	}

	if err := service.locations.Update(ctx, id, lat, lng); err != nil {
		return err
	}

	if driver.Status == StatusOffline {
		if err := service.driverRepo.TryGoOnline(ctx, id); err != nil {
			slog.Error("issue updating driver status", "prev_status", driver.Status, "error", err)
		}
	}

	return nil
}
