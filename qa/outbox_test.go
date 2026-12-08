package qa

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nedpals/skylab/internal/allocation"
	"github.com/nedpals/skylab/internal/booking"
	"github.com/nedpals/skylab/internal/driver"
	"github.com/nedpals/skylab/internal/httpapi"
	"github.com/nedpals/skylab/internal/kafka"
	"github.com/nedpals/skylab/internal/outbox"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestHTTPBookingSurvivesKafkaOutage(t *testing.T) {
	f := newFixture(t, true)
	broker := kafkaClient(t)
	createBookingTopic(t, broker)
	producer, failed, restoreKafka := kafkaOutageProducer(t)
	relay := startOutboxRelay(t, f.outbox, producer)

	router := httpapi.NewRouter(booking.NewService(f.rides, f.outbox, nil), nil)
	rec := request(router, "POST", "/api/v1/rides", goodPickup, "application/json")
	if rec.Code != http.StatusCreated {
		t.Fatalf("booking during Kafka outage: HTTP %d body=%q; want 201 with a durable outbox event", rec.Code, rec.Body)
	}
	var created struct {
		RideID uuid.UUID `json:"ride_id"`
	}
	must(t, json.Unmarshal(rec.Body.Bytes(), &created))
	if created.RideID == uuid.Nil {
		t.Fatal("booking response has no ride ID")
	}
	rideID := created.RideID.String()
	f.checkRide(t, rideID, booking.StatusPending, "")
	var entries []outbox.OutboxEntry
	must(t, f.db.SelectContext(f.ctx, &entries, "SELECT id, event_type, payload FROM outbox_events WHERE aggregate_id = $1", rideID))
	if len(entries) != 1 {
		t.Fatalf("accepted ride has %d outbox rows; want 1", len(entries))
	}
	if entries[0].EventType != string(booking.TopicRideRequested) || entries[0].ID == uuid.Nil {
		t.Fatalf("wrong outbox topic or missing event ID: %+v", entries[0])
	}
	checkRideEvent(t, entries[0].Payload, rideID)
	waitForPublishFailure(t, failed, relay)
	if outboxPublished(t, f, entries[0].ID) {
		t.Fatal("outbox event was marked published during the outage")
	}
	f.checkRide(t, rideID, booking.StatusPending, "")

	driverID := f.createDriver(t, driver.StatusAvailable)
	must(t, f.locations.Update(f.ctx, driverID, pickupLat, pickupLng))
	// Give the fixture driver time to remain eligible while Kafka reconnects.
	refreshed, err := f.rdb.Expire(f.ctx, "driver:"+driverID+":heartbeat", 30*time.Second).Result()
	must(t, err)
	if !refreshed {
		t.Fatal("fixture heartbeat expired before setup completed")
	}
	worker := startAllocationConsumer(t, string(booking.TopicRideRequested), uuid.NewString(), allocation.NewHandler(f.match).HandleRideRequested)
	restoreKafka()

	recoveryCtx := testContext(t, 10*time.Second)
	var status booking.RideStatus
	eventually(t, recoveryCtx, func() bool {
		select {
		case err := <-relay:
			t.Fatalf("relay exited during recovery: %v", err)
		case err := <-worker:
			t.Fatalf("worker exited during recovery: %v", err)
		default:
		}
		ride, err := f.rides.GetByID(f.ctx, rideID)
		must(t, err)
		status = ride.Status
		return outboxPublished(t, f, entries[0].ID) && status != booking.StatusPending
	}, func() string { return fmt.Sprintf("ride %s stayed %s after Kafka recovery", rideID, status) })
	f.checkRide(t, rideID, booking.StatusMatched, driverID)
	f.checkDriver(t, driverID, driver.StatusReserved)
}

func TestBookingRollsBackWhenOutboxInsertFails(t *testing.T) {
	f := newFixture(t, false)
	_, err := f.db.ExecContext(f.ctx, "ALTER TABLE outbox_events ADD CONSTRAINT qa_reject_outbox_event CHECK (false)")
	must(t, err)
	ride, err := booking.NewService(f.rides, f.outbox, nil).Create(f.ctx, pickupLat, pickupLng)
	var pgErr *pgconn.PgError
	if ride != nil || !errors.As(err, &pgErr) || pgErr.ConstraintName != "qa_reject_outbox_event" {
		t.Errorf("booking returned ride=%v error=%v; want the injected outbox insert failure", ride, err)
	}
	var rides, events int
	must(t, f.db.QueryRowContext(f.ctx, "SELECT (SELECT count(*) FROM rides), (SELECT count(*) FROM outbox_events)").Scan(&rides, &events))
	if rides != 0 || events != 0 {
		t.Errorf("failed booking persisted %d rides and %d outbox rows; want both zero", rides, events)
	}
}

func TestOutboxRelayRetriesKafkaAndPublishesRideJSON(t *testing.T) {
	f := newFixture(t, false)
	producer, failed, restoreKafka := kafkaOutageProducer(t)
	id, rideID, reader, relay := startSeededRelay(t, f, producer)
	waitForPublishFailure(t, failed, relay)
	if outboxPublished(t, f, id) {
		t.Fatalf("event %s was marked published after a failed send", id)
	}
	restoreKafka()
	record := readOutboxRecord(t, reader)
	checkRideEvent(t, record.Value, rideID)
	for _, h := range record.Headers {
		if h.Key == "event_id" && string(h.Value) == id.String() {
			waitForPublished(t, f, id, relay)
			return
		}
	}
	t.Fatalf("Kafka record missing persisted event ID %s in headers: %v", id, record.Headers)
}

func TestOutboxRelayRecoversFromTransientMarkPublishedFailure(t *testing.T) {
	f := newFixture(t, false)
	// nextval survives rollback, so only the first attempt to mark sent fails.
	_, err := f.db.ExecContext(f.ctx, `
		CREATE SEQUENCE qa_mark_attempt;
		CREATE FUNCTION qa_fail_first_mark() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF nextval('qa_mark_attempt') = 1 THEN
				RAISE EXCEPTION 'QA transient mark failure' USING ERRCODE = '40001';
			END IF;
			RETURN NEW;
		END;
		$$;
		CREATE TRIGGER qa_fail_first_mark BEFORE UPDATE OF published_at ON outbox_events
		FOR EACH ROW EXECUTE FUNCTION qa_fail_first_mark();`)
	must(t, err)
	id, rideID, reader, relay := startSeededRelay(t, f, kafkaClient(t))
	checkRideEvent(t, readOutboxRecord(t, reader).Value, rideID)
	waitForPublished(t, f, id, relay)
}

func startSeededRelay(t *testing.T, f *fixture, producer *kgo.Client) (uuid.UUID, string, *kgo.Client, <-chan error) {
	t.Helper()
	topic := newTopicName()
	createTopic(t, f.ctx, kafkaClient(t), topic)
	rideID := f.createRide(t)
	var id uuid.UUID
	// Seed the outbox directly so booking failures cannot mask relay failures.
	must(t, f.db.GetContext(f.ctx, &id, `
		INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload)
		VALUES ('rides', $1, $2, $3) RETURNING id`, rideID, topic, eventFor(t, rideID)))
	reader := kafkaClient(t, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtStart()}}))
	return id, rideID, reader, startOutboxRelay(t, f.outbox, producer)
}

func checkRideEvent(t *testing.T, payload []byte, rideID string) {
	t.Helper()
	var event booking.RideRequestedEvent
	must(t, json.Unmarshal(payload, &event))
	if event.RideID.String() != rideID || event.PickupLatitude != pickupLat || event.PickupLongitude != pickupLng {
		t.Fatalf("ride event=%+v; want ride %s with pickup (%v, %v)", event, rideID, pickupLat, pickupLng)
	}
}

func readOutboxRecord(t *testing.T, reader *kgo.Client) *kgo.Record {
	t.Helper()
	ctx := testContext(t, 10*time.Second)
	fetches := reader.PollRecords(ctx, 1)
	if errs := fetches.Errors(); len(errs) > 0 {
		t.Fatalf("fetch published outbox record: %v", errs)
	}
	it := fetches.RecordIter()
	if it.Done() {
		t.Fatal("Kafka returned no outbox record")
	}
	return it.Next()
}

func outboxPublished(t *testing.T, f *fixture, id uuid.UUID) bool {
	t.Helper()
	var published bool
	must(t, f.db.GetContext(f.ctx, &published, "SELECT published_at IS NOT NULL FROM outbox_events WHERE id = $1", id))
	return published
}

func waitForPublished(t *testing.T, f *fixture, id uuid.UUID, relay <-chan error) {
	t.Helper()
	ctx := testContext(t, 10*time.Second)
	eventually(t, ctx, func() bool {
		select {
		case err := <-relay:
			t.Fatalf("relay exited with event %s still pending: %v", id, err)
		default:
		}
		return outboxPublished(t, f, id)
	}, func() string { return fmt.Sprintf("event %s was never marked published", id) })
}

func startOutboxRelay(t *testing.T, repo *outbox.Repository, producer *kgo.Client) <-chan error {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		result <- outbox.NewRelay(repo, kafka.NewEventProducer(producer)).Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("outbox relay did not stop within 5 seconds")
		}
	})
	return result
}

func kafkaOutageProducer(t *testing.T) (*kgo.Client, <-chan error, func()) {
	t.Helper()
	var available atomic.Bool
	failed := make(publishFailures, 1)
	dialer := &net.Dialer{Timeout: time.Second}
	producer := kafkaClient(t, kgo.RecordDeliveryTimeout(time.Second), kgo.WithHooks(failed),
		kgo.Dialer(func(ctx context.Context, network, addr string) (net.Conn, error) {
			if !available.Load() {
				return nil, errors.New("QA blocked Kafka connection")
			}
			return dialer.DialContext(ctx, network, addr)
		}))
	return producer, failed, func() { available.Store(true) }
}

func waitForPublishFailure(t *testing.T, failed, relay <-chan error) {
	t.Helper()
	ctx := testContext(t, 10*time.Second)
	select {
	case err := <-failed:
		t.Logf("observed Kafka publish failure: %v", err)
	case err := <-relay:
		t.Fatalf("relay exited during Kafka outage: %v", err)
	case <-ctx.Done():
		t.Fatal("relay never reported a publish attempt failing")
	}
}

type publishFailures chan error

func (failed publishFailures) OnProduceRecordUnbuffered(_ *kgo.Record, err error) {
	if err != nil {
		select {
		case failed <- err:
		default:
		}
	}
}
