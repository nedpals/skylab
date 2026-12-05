package driver

import "context"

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
	return service.driverRepo.Create(ctx, name)
}
