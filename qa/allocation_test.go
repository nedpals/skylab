package qa

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nedpals/skylab/internal/allocation"
	"github.com/nedpals/skylab/internal/booking"
	"github.com/nedpals/skylab/internal/driver"
)

func raceCalls(t *testing.T, calls []func() error) []error {
	t.Helper()
	ctx := testContext(t, 10*time.Second)
	var ready sync.WaitGroup
	ready.Add(len(calls))
	start := make(chan struct{})
	type result struct {
		index int
		err   error
	}
	results := make(chan result, len(calls))
	for i, call := range calls {
		go func() {
			ready.Done()
			<-start
			results <- result{i, call()}
		}()
	}
	ready.Wait()
	close(start)
	errs := make([]error, len(calls))
	for range calls {
		select {
		case r := <-results:
			errs[r.index] = r.err
		case <-ctx.Done():
			t.Fatal("concurrent operations did not finish within 10 seconds")
		}
	}
	return errs
}

func TestConcurrentRidesCompeteForOneDriver(t *testing.T) {
	f := newFixture(t, true)
	driverID := f.createDriver(t, driver.StatusAvailable)
	must(t, f.locations.Update(f.ctx, driverID, pickupLat, pickupLng))
	var calls []func() error
	var ids []string
	for range 8 {
		id := f.createRide(t)
		ids = append(ids, id)
		calls = append(calls, func() error { return f.match.FindAndAllocate(f.ctx, id) })
	}
	for _, err := range raceCalls(t, calls) {
		must(t, err)
	}
	matches := 0
	for _, id := range ids {
		r, err := f.rides.GetByID(f.ctx, id)
		must(t, err)
		if r.Status == booking.StatusMatched {
			matches++
			f.checkRide(t, id, booking.StatusMatched, driverID)
		} else {
			f.checkRide(t, id, booking.StatusUnmatched, "")
		}
	}
	if matches != 1 {
		t.Errorf("matched rides=%d; want exactly one", matches)
	}
	f.checkDriver(t, driverID, driver.StatusReserved)
}

func TestConcurrentDriversCompeteForOneRide(t *testing.T) {
	f := newFixture(t, false)
	rideID := f.createRide(t)
	var calls []func() error
	var ids []string
	for range 8 {
		id := f.createDriver(t, driver.StatusAvailable)
		ids = append(ids, id)
		calls = append(calls, func() error { return f.allocation.TryAllocate(f.ctx, rideID, id) })
	}
	winners := 0
	for i, err := range raceCalls(t, calls) {
		if err == nil {
			winners++
			f.checkRide(t, rideID, booking.StatusMatched, ids[i])
			f.checkDriver(t, ids[i], driver.StatusReserved)
			continue
		}
		if !errors.Is(err, allocation.ErrInvalidRide) {
			t.Errorf("losing allocation returned %v; want ErrInvalidRide", err)
		}
		f.checkDriver(t, ids[i], driver.StatusAvailable)
	}
	if winners != 1 {
		t.Errorf("successful allocations=%d; want exactly one", winners)
	}
}

func TestConcurrentMatchedAndUnmatchedTransitions(t *testing.T) {
	f := newFixture(t, false)
	winners := map[booking.RideStatus]int{}
	for range 12 {
		rideID := f.createRide(t)
		driverID := f.createDriver(t, driver.StatusAvailable)
		errs := raceCalls(t, []func() error{
			func() error { return f.allocation.TryAllocate(f.ctx, rideID, driverID) },
			func() error { return f.rides.TryMarkUnmatched(f.ctx, rideID) },
		})
		must(t, errs[1])
		if errs[0] == nil {
			winners[booking.StatusMatched]++
			f.checkRide(t, rideID, booking.StatusMatched, driverID)
			f.checkDriver(t, driverID, driver.StatusReserved)
		} else {
			if !errors.Is(errs[0], allocation.ErrInvalidRide) {
				t.Errorf("allocation returned %v; want ErrInvalidRide", errs[0])
			}
			winners[booking.StatusUnmatched]++
			f.checkRide(t, rideID, booking.StatusUnmatched, "")
			f.checkDriver(t, driverID, driver.StatusAvailable)
		}
	}
	t.Logf("observed terminal states: %v", winners)
}

func TestAllocationRollsBackDriverReservation(t *testing.T) {
	f := newFixture(t, false)
	rideID := f.createRide(t)
	driverID := f.createDriver(t, driver.StatusAvailable)
	_, err := f.db.ExecContext(f.ctx, "ALTER TABLE rides ADD CONSTRAINT qa_reject_match CHECK (status <> 'matched')")
	must(t, err)
	err = f.allocation.TryAllocate(f.ctx, rideID, driverID)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.ConstraintName != "qa_reject_match" {
		t.Fatalf("allocation error=%v; want injected ride-write failure", err)
	}
	f.checkRide(t, rideID, booking.StatusPending, "")
	f.checkDriver(t, driverID, driver.StatusAvailable)
	_, err = f.db.ExecContext(f.ctx, "ALTER TABLE rides DROP CONSTRAINT qa_reject_match")
	must(t, err)
	must(t, f.allocation.TryAllocate(f.ctx, rideID, driverID))
	f.checkRide(t, rideID, booking.StatusMatched, driverID)
	f.checkDriver(t, driverID, driver.StatusReserved)
}

func TestAllocationWithoutAvailableDrivers(t *testing.T) {
	for _, scenario := range []string{"empty index", "outside radius", "reserved nearby", "expired heartbeat"} {
		t.Run(scenario, func(t *testing.T) {
			f := newFixture(t, true)
			rideID := f.createRide(t)
			if scenario != "empty index" {
				status := driver.StatusAvailable
				lat := float64(pickupLat)
				if scenario == "reserved nearby" {
					status = driver.StatusReserved
				}
				if scenario == "outside radius" {
					lat++
				}
				id := f.createDriver(t, status)
				must(t, f.locations.Update(f.ctx, id, lat, pickupLng))
				if scenario == "expired heartbeat" {
					heartbeat := "driver:" + id + ":heartbeat"
					changed, err := f.rdb.PExpire(f.ctx, heartbeat, 40*time.Millisecond).Result()
					must(t, err)
					if !changed {
						t.Fatal("fixture heartbeat missing")
					}
					ctx := testContext(t, 2*time.Second)
					eventually(t, ctx, func() bool {
						exists, err := f.rdb.Exists(ctx, heartbeat).Result()
						must(t, err)
						return exists == 0
					}, func() string { return "heartbeat did not expire" })
					nearby, err := f.locations.FindNearby(f.ctx, pickupLat, pickupLng, 3, 10)
					must(t, err)
					if len(nearby) != 1 {
						t.Fatalf("want stale geospatial member to remain; got %v", nearby)
					}
				}
				defer f.checkDriver(t, id, status)
			}
			must(t, f.match.FindAndAllocate(f.ctx, rideID))
			f.checkRide(t, rideID, booking.StatusUnmatched, "")
		})
	}
}

func TestLocationUpdatesPreserveReservation(t *testing.T) {
	f := newFixture(t, true)
	rideID := f.createRide(t)
	id := f.createDriver(t, driver.StatusOffline)
	service := driver.NewService(f.drivers, f.locations)
	must(t, service.UpdateLocation(f.ctx, id, pickupLat, pickupLng))
	must(t, f.match.FindAndAllocate(f.ctx, rideID))
	f.checkRide(t, rideID, booking.StatusMatched, id)
	f.checkDriver(t, id, driver.StatusReserved)
	must(t, service.UpdateLocation(f.ctx, id, pickupLat+0.001, pickupLng+0.001))
	f.checkDriver(t, id, driver.StatusReserved)
	f.checkRide(t, rideID, booking.StatusMatched, id)
	pos, err := service.GetLocationByID(f.ctx, id)
	must(t, err)
	if math.Abs(pos.Latitude-(pickupLat+0.001)) > 0.00001 || math.Abs(pos.Longitude-(pickupLng+0.001)) > 0.00001 {
		t.Errorf("updated coordinates not stored: %+v", pos)
	}
}

func TestHeartbeatRemainsOnlineUntilRedisExpiry(t *testing.T) {
	f := newFixture(t, true)
	id := f.createDriver(t, driver.StatusAvailable)
	must(t, f.locations.Update(f.ctx, id, pickupLat, pickupLng))
	key := fmt.Sprintf("driver:%s:heartbeat", id)
	changed, err := f.rdb.PExpire(f.ctx, key, 450*time.Millisecond).Result()
	must(t, err)
	if !changed {
		t.Fatal("fixture heartbeat missing")
	}
	online, err := f.locations.IsOnline(f.ctx, id)
	must(t, err)
	ttl, err := f.rdb.PTTL(f.ctx, key).Result()
	must(t, err)
	if ttl <= 0 {
		t.Fatalf("fixture heartbeat unexpectedly expired during check: PTTL=%s", ttl)
	}
	if !online {
		t.Errorf("driver reported offline while Redis heartbeat still had %s remaining", ttl)
	}
}

func TestLocationLookupForDriverWithoutPosition(t *testing.T) {
	f := newFixture(t, true)
	defer func() {
		if panicValue := recover(); panicValue != nil {
			t.Errorf("lookup panicked: %v; want ErrNotFound", panicValue)
		}
	}()
	id := f.createDriver(t, driver.StatusOffline)
	_, err := driver.NewService(f.drivers, f.locations).GetLocationByID(f.ctx, id)
	if !errors.Is(err, driver.ErrNotFound) {
		t.Errorf("lookup returned %v; want ErrNotFound", err)
	}
}
