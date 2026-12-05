package allocation

import (
	"context"
	"errors"

	"github.com/nedpals/skylab/internal/booking"
	"github.com/nedpals/skylab/internal/driver"
)

const DriverFindRadiusKm = 3
const DriverFindMaxCount = 10

type Service struct {
	allocationRepo *Repository
	bookingRepo    *booking.Repository
	locations      *driver.LocationStore
}

func NewService(allocationRepo *Repository, bookingRepo *booking.Repository, locations *driver.LocationStore) *Service {
	return &Service{
		allocationRepo: allocationRepo,
		bookingRepo:    bookingRepo,
		locations:      locations,
	}
}

func (s *Service) FindAndAllocate(ctx context.Context, rideId string) error {
	// check the latest state of the ride
	ride, err := s.bookingRepo.GetByID(ctx, rideId)
	if err != nil {
		if errors.Is(err, booking.ErrNotFound) {
			return ErrInvalidRide
		}

		return err
	}

	if ride.Status != booking.StatusPending {
		return ErrInvalidRide
	}

	foundDrivers, err := s.locations.FindNearby(ctx, ride.PickupLatitude, ride.PickupLongitude, DriverFindRadiusKm, DriverFindMaxCount)
	if err != nil {
		return err
	}

	for _, driverKey := range foundDrivers {
		driverId := driver.DeriveIdFromKey(driverKey)

		// check driver status
		isDriverOnline, err := s.locations.IsOnline(ctx, driverId)
		if err != nil {
			return err
		}

		if !isDriverOnline {
			// stale driver. continue
			continue
		}

		if err := s.allocationRepo.TryAllocate(ctx, rideId, driverId); err != nil {
			if errors.Is(err, ErrNotReserved) {
				// look for another driver
				continue
			}
			return err
		}

		// driver allocated, remove the location
		if err := s.locations.RemoveLocation(ctx, driverId); err != nil {
			return err
		}

		return nil
	}

	// if not drivers available, set booking to unmatch
	if err := s.bookingRepo.UpdateStatus(ctx, rideId, booking.StatusUnmatched); err != nil {
		return err
	}

	return nil
}
