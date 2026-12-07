package qa

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nedpals/skylab/internal/allocation"
	"github.com/nedpals/skylab/internal/booking"
	"github.com/nedpals/skylab/internal/driver"
	"github.com/nedpals/skylab/internal/httpapi"
	"github.com/nedpals/skylab/internal/kafka"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const goodPickup = `{"pickup_lat":14.55,"pickup_lng":121.02}`
const goodPosition = `{"lat":14.55,"lng":121.02}`

func request(router http.Handler, method, path, body, contentType string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", contentType)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
}

func TestHTTPRejectsMalformedJSON(t *testing.T) {
	// Services handle domain input. These requests must be rejected before reaching them.
	router := httpapi.NewRouter(nil, nil)
	for _, test := range []struct{ name, method, path, body, contentType string }{
		{"truncated", "POST", "/api/v1/rides", `{"pickup_lat":`, "application/json"},
		{"wrong coordinate type", "POST", "/api/v1/rides", `{"pickup_lat":"north"}`, "application/json"},
		{"wrong media type", "POST", "/api/v1/drivers", `{"name":"QA"}`, "text/plain"},
		{"empty body", "PATCH", "/api/v1/drivers/any/location", "", "application/json"},
		{"JSON array", "POST", "/api/v1/rides", `[]`, "application/json"},
	} {
		t.Run(test.name, func(t *testing.T) {
			rec := request(router, test.method, test.path, test.body, test.contentType)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status=%d body=%q; want 400", rec.Code, rec.Body)
			}
		})
	}
}

func TestHTTPHealth(t *testing.T) {
	rec := request(httpapi.NewRouter(nil, nil), "GET", "/healthz", "", "")
	if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
		t.Errorf("health response: status=%d body=%q", rec.Code, rec.Body)
	}
}

func TestHTTPRejectsInvalidDomainInput(t *testing.T) {
	f := newFixture(t, true)
	router := httpapi.NewRouter(booking.NewService(f.rides, nil), driver.NewService(f.drivers, f.locations))
	id := f.createDriver(t, driver.StatusOffline)
	for _, test := range []struct{ name, method, path, body string }{
		{"out-of-range pickup", "POST", "/api/v1/rides", `{"pickup_lat":91,"pickup_lng":0}`},
		{"blank driver name", "POST", "/api/v1/drivers", `{"name":" "}`},
		{"out-of-range driver location", "PATCH", "/api/v1/drivers/" + id + "/location", `{"lat":0,"lng":181}`},
		{"malformed ride ID", "GET", "/api/v1/rides/not-a-uuid", ""},
		{"malformed driver ID", "PATCH", "/api/v1/drivers/not-a-uuid/location", goodPosition},
		{"unknown driver ID", "PATCH", "/api/v1/drivers/" + uuid.NewString() + "/location", goodPosition},
	} {
		t.Run(test.name, func(t *testing.T) {
			rec := request(router, test.method, test.path, test.body, "application/json")
			if rec.Code < 400 || rec.Code >= 500 {
				t.Errorf("status=%d body=%q; want a client error (4xx)", rec.Code, rec.Body)
			}
		})
	}
	var rideCount, driverCount int
	must(t, f.db.GetContext(f.ctx, &rideCount, "SELECT count(*) FROM rides"))
	must(t, f.db.GetContext(f.ctx, &driverCount, "SELECT count(*) FROM drivers"))
	if rideCount != 0 || driverCount != 1 {
		t.Errorf("invalid requests left %d rides and %d drivers; want zero rides and one fixture driver", rideCount, driverCount)
	}
	f.checkDriver(t, id, driver.StatusOffline)
}

func TestHTTPRejectsTrailingJSON(t *testing.T) {
	f := newFixture(t, false)
	router := httpapi.NewRouter(nil, driver.NewService(f.drivers, nil))
	rec := request(router, "POST", "/api/v1/drivers", `{"name":"QA"} {"name":"second object"}`, "application/json")
	var count int
	must(t, f.db.GetContext(f.ctx, &count, "SELECT COUNT(*) FROM drivers"))
	if rec.Code != http.StatusBadRequest || count != 0 {
		t.Errorf("status=%d persisted drivers=%d; want 400 and no driver", rec.Code, count)
	}
}

func TestHTTPBookingToKafkaToAllocation(t *testing.T) {
	f := newFixture(t, true)
	producer := kafkaClient(t)
	topic := string(booking.TopicRideRequested)
	createBookingTopic(t, producer)
	group := uuid.NewString()
	worker := startConsumer(t, topic, group, allocation.NewHandler(f.match).HandleRideRequested)
	router := httpapi.NewRouter(booking.NewService(f.rides, kafka.NewEventProducer(producer)), driver.NewService(f.drivers, f.locations))
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)
	runHTTPAllocation(t, server.URL)
	select {
	case err := <-worker:
		t.Fatalf("worker stopped unexpectedly: %v", err)
	default:
	}
}

func createBookingTopic(t *testing.T, client *kgo.Client) {
	t.Helper()
	ctx := testContext(t, 10*time.Second)
	req := kmsg.NewPtrCreateTopicsRequest()
	req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: string(booking.TopicRideRequested), NumPartitions: 1, ReplicationFactor: 1}}
	resp, err := req.RequestWith(ctx, client)
	must(t, err)
	if len(resp.Topics) != 1 || (resp.Topics[0].ErrorCode != 0 && resp.Topics[0].ErrorCode != kerr.TopicAlreadyExists.Code) {
		t.Fatalf("create booking topic: %+v", resp.Topics)
	}
}

func TestHTTPBookingDoesNotAcknowledgeAnUndeliverableRide(t *testing.T) {
	f := newFixture(t, false)
	// Bind a real socket but never accept/read Kafka traffic. Other services stay healthy.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	t.Cleanup(func() { listener.Close() })
	producer, err := kgo.NewClient(kgo.SeedBrokers(listener.Addr().String()), kgo.RequestTimeoutOverhead(250*time.Millisecond), kgo.RecordDeliveryTimeout(time.Second))
	must(t, err)
	t.Cleanup(producer.Close)
	router := httpapi.NewRouter(booking.NewService(f.rides, kafka.NewEventProducer(producer)), nil)
	rec := request(router, "POST", "/api/v1/rides", goodPickup, "application/json")
	if rec.Code >= 200 && rec.Code < 300 {
		var response struct {
			RideID uuid.UUID `json:"ride_id"`
		}
		must(t, json.Unmarshal(rec.Body.Bytes(), &response))
		f.checkRide(t, response.RideID.String(), booking.StatusPending, "")
		t.Errorf("API acknowledged ride %s with HTTP %d although Kafka could not accept the event and the ride remained pending", response.RideID, rec.Code)
	}
}

func TestRedisFailureDoesNotRefreshHeartbeat(t *testing.T) {
	f := newFixture(t, true)
	id := f.createDriver(t, driver.StatusOffline)
	must(t, f.rdb.Set(f.ctx, "driver_locations", "QA invalid index type", 0).Err())
	router := httpapi.NewRouter(nil, driver.NewService(f.drivers, f.locations))
	rec := request(router, "PATCH", "/api/v1/drivers/"+id+"/location", goodPosition, "application/json")
	if rec.Code < 500 || !strings.Contains(rec.Body.String(), "WRONGTYPE") {
		t.Fatalf("status=%d body=%q; want injected Redis write failure", rec.Code, rec.Body)
	}
	f.checkDriver(t, id, driver.StatusOffline)
	ttl, err := f.rdb.PTTL(f.ctx, "driver:"+id+":heartbeat").Result()
	must(t, err)
	if ttl > 0 {
		t.Errorf("failed location update refreshed the heartbeat for %s", ttl)
	}
}

func TestHTTPLocationReportsFailureToMakeDriverAvailable(t *testing.T) {
	f := newFixture(t, true)
	id := f.createDriver(t, driver.StatusOffline)
	_, err := f.db.ExecContext(f.ctx, "ALTER TABLE drivers ADD CONSTRAINT qa_reject_available CHECK (status <> 'available')")
	must(t, err)
	router := httpapi.NewRouter(nil, driver.NewService(f.drivers, f.locations))
	rec := request(router, "PATCH", "/api/v1/drivers/"+id+"/location", goodPosition, "application/json")
	f.checkDriver(t, id, driver.StatusOffline)
	online, err := f.locations.IsOnline(f.ctx, id)
	must(t, err)
	if rec.Code >= 200 && rec.Code < 300 {
		t.Errorf("HTTP %d reported successful location update with driver still offline in PostgreSQL and Redis online=%v", rec.Code, online)
	}
}

func TestAllocationRedisFailureKeepsRidePending(t *testing.T) {
	f := newFixture(t, true)
	rideID := f.createRide(t)
	id := f.createDriver(t, driver.StatusAvailable)
	must(t, f.rdb.Set(f.ctx, "driver_locations", "QA invalid index type", 0).Err())
	err := f.match.FindAndAllocate(f.ctx, rideID)
	if err == nil || !strings.Contains(err.Error(), "WRONGTYPE") {
		t.Fatalf("allocation error=%v; want injected Redis read failure", err)
	}
	f.checkRide(t, rideID, booking.StatusPending, "")
	f.checkDriver(t, id, driver.StatusAvailable)
}
