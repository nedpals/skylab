package driver

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/nedpals/skylab/internal/geo"
	"github.com/redis/go-redis/v9"
)

type LocationStore struct {
	redisClient *redis.Client
}

func NewLocationStore(redisClient *redis.Client) *LocationStore {
	return &LocationStore{
		redisClient: redisClient,
	}
}

func driverKey(id string) string {
	return fmt.Sprintf("driver:%s", id)
}

func heartbeatKey(id string) string {
	return driverKey(id) + ":heartbeat"
}

func DeriveIdFromKey(driverKey string) string {
	return strings.TrimPrefix(driverKey, "driver:")
}

const driverLocationsKey = "driver_locations"

const heartbeatTTL = 450 * time.Millisecond

func (store *LocationStore) Update(ctx context.Context, driverId string, lat float64, lng float64) error {
	if !geo.CoordsIsValid(lat, lng) {
		return geo.ErrInvalidLocation
	}

	_, err := store.redisClient.TxPipelined(ctx, func(p redis.Pipeliner) error {
		err := p.GeoAdd(ctx, driverLocationsKey, &redis.GeoLocation{
			Name:      driverKey(driverId),
			Latitude:  lat,
			Longitude: lng,
		}).Err()

		if err == nil {
			p.Set(ctx, heartbeatKey(driverId), 1, heartbeatTTL)
		}

		return err
	})

	if err != nil {
		return fmt.Errorf("update driver location: %w", err)
	}

	return nil
}

func (store *LocationStore) Get(ctx context.Context, driverId string) (lat, lng float64, err error) {
	pos, err := store.redisClient.GeoPos(ctx, driverLocationsKey, driverKey(driverId)).Result()
	if err != nil {
		return -1, -1, fmt.Errorf("get driver location: %w", err)
	}

	// do a nil check on first member because of how redis geopos represents missing member
	if len(pos) == 0 || pos[0] == nil {
		return -1, -1, ErrNotFound
	}

	currentPos := pos[0]
	return currentPos.Latitude, currentPos.Longitude, nil
}

func (store *LocationStore) FindNearby(ctx context.Context, lat, lng float64, radiusKm float64, limit int) ([]string, error) {
	driverKeys, err := store.redisClient.GeoSearch(ctx, driverLocationsKey, &redis.GeoSearchQuery{
		Latitude:   lat,
		Longitude:  lng,
		Radius:     radiusKm,
		RadiusUnit: "km",
		Sort:       "ASC",
		Count:      limit,
	}).Result()

	if err != nil {
		return nil, fmt.Errorf("find nearby drivers: %w", err)
	}

	return driverKeys, nil
}

func (store *LocationStore) IsOnline(ctx context.Context, driverId string) (bool, error) {
	heartbeatLeft, err := store.redisClient.TTL(ctx, heartbeatKey(driverId)).Result()
	if err != nil {
		return false, fmt.Errorf("driver is online: %w", err)
	}

	return heartbeatLeft > 0, err
}

func (store *LocationStore) RemoveLocation(ctx context.Context, driverId string) error {
	_, err := store.redisClient.ZRem(ctx, driverLocationsKey, driverKey(driverId)).Result()
	if err != nil {
		return fmt.Errorf("remove driver location: %w", err)
	}

	return nil
}
