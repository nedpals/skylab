package allocation

import "github.com/nedpals/skylab/internal/driver"

type Service struct {
	driverRepo *Repository
	locations  *driver.LocationStore
}

func NewService(driverRepo *Repository, locations *driver.LocationStore) *Service {
	return &Service{
		driverRepo: driverRepo,
		locations:  locations,
	}
}
