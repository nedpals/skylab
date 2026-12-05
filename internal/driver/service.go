package driver

import (
	"context"
	"math"
	"strings"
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
	if math.IsNaN(lat) || math.IsNaN(lng) ||
		lat < -85.05112878 || lat > 85.05112878 ||
		lng < -180 || lng > 180 {
		return ErrInvalidLocation
	}

	if _, err := service.driverRepo.GetByID(ctx, id); err != nil {
		return err
	}

	// i guess updating the driver status first is better rather
	// than having redis only knowing the latest status
	if err := service.driverRepo.UpdateStatus(ctx, id, StatusAvailable); err != nil {
		return err
	}

	return service.locations.Update(ctx, id, lat, lng)
}
