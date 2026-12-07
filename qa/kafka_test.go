package qa

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nedpals/skylab/internal/allocation"
	"github.com/nedpals/skylab/internal/booking"
	"github.com/nedpals/skylab/internal/driver"
	"github.com/nedpals/skylab/internal/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func committedOffset(ctx context.Context, client *kgo.Client, group, topic string) int64 {
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Groups = []kmsg.OffsetFetchRequestGroup{{
		Group: group, Topics: []kmsg.OffsetFetchRequestGroupTopic{{Topic: topic, Partitions: []int32{0}}},
	}}
	resp, err := req.RequestWith(ctx, client)
	if err == nil && len(resp.Groups) == 1 && resp.Groups[0].ErrorCode == 0 {
		for _, entry := range resp.Groups[0].Topics {
			if entry.Topic == topic && len(entry.Partitions) == 1 && entry.Partitions[0].ErrorCode == 0 {
				return entry.Partitions[0].Offset
			}
		}
	}
	return -2
}

func eventFor(t *testing.T, id string) []byte {
	t.Helper()
	ride := &booking.Ride{ID: uuid.MustParse(id), PickupLatitude: pickupLat, PickupLongitude: pickupLng}
	payload, err := json.Marshal(booking.NewRideRequestedEvent(ride))
	must(t, err)
	return payload
}

func TestKafkaConsumerContinuesAndCommits(t *testing.T) {
	for _, scenario := range []string{"continuous", "invalid before valid", "duplicate before next ride"} {
		t.Run(scenario, func(t *testing.T) {
			f := newFixture(t, true)
			client := kafkaClient(t)
			topic, group := newTopicName(), uuid.NewString()
			createTopic(t, f.ctx, client, topic)
			id1 := f.createDriver(t, driver.StatusAvailable)
			must(t, f.locations.Update(f.ctx, id1, pickupLat, pickupLng))
			id2 := f.createDriver(t, driver.StatusAvailable)
			must(t, f.locations.Update(f.ctx, id2, pickupLat+0.001, pickupLng))
			ride1, ride2 := f.createRide(t), f.createRide(t)
			event1, event2 := eventFor(t, ride1), eventFor(t, ride2)
			worker := startConsumer(t, topic, group, allocation.NewHandler(f.match).HandleRideRequested)
			if scenario == "invalid before valid" {
				for _, invalid := range []string{"{broken", "{}", "{\"ride_id\":\"not-a-uuid\"}"} {
					publish(t, f.ctx, client, topic, []byte(invalid))
				}
			}
			first := publish(t, f.ctx, client, topic, event1)
			waitForCommit(t, client, worker, topic, group, first.Offset+1)
			original, err := f.rides.GetByID(f.ctx, ride1)
			must(t, err)
			f.checkRide(t, ride1, booking.StatusMatched, id1)
			if scenario == "duplicate before next ride" {
				duplicate := publish(t, f.ctx, client, topic, event1)
				waitForCommit(t, client, worker, topic, group, duplicate.Offset+1)
				after, err := f.rides.GetByID(f.ctx, ride1)
				must(t, err)
				f.checkRide(t, ride1, booking.StatusMatched, id1)
				f.checkDriver(t, id2, driver.StatusAvailable)
				if original.UpdatedAt == nil || after.UpdatedAt == nil || !after.UpdatedAt.Equal(*original.UpdatedAt) {
					t.Errorf("duplicate changed ride update timestamp from %v to %v", original.UpdatedAt, after.UpdatedAt)
				}
			}
			second := publish(t, f.ctx, client, topic, event2)
			waitForCommit(t, client, worker, topic, group, second.Offset+1)
			f.checkRide(t, ride2, booking.StatusMatched, id2)
			f.checkDriver(t, id1, driver.StatusReserved)
			f.checkDriver(t, id2, driver.StatusReserved)
		})
	}
}

func waitForCommit(t *testing.T, client *kgo.Client, worker <-chan error, topic, group string, want int64) {
	t.Helper()
	ctx := testContext(t, 10*time.Second)
	var actual int64
	eventually(t, ctx, func() bool {
		select {
		case err := <-worker:
			t.Fatalf("consumer exited before committing offset %d: %v", want, err)
		default:
		}
		actual = committedOffset(ctx, client, group, topic)
		return actual >= want
	}, func() string {
		return fmt.Sprintf("Kafka committed offset %d; want at least %d for %s", actual, want, topic)
	})
	t.Logf("consumer group committed offset %d (expected >= %d)", actual, want)
}

func TestKafkaRedeliversAfterTransientAllocationFailure(t *testing.T) {
	f := newFixture(t, true)
	client := kafkaClient(t)
	topic, group := newTopicName(), uuid.NewString()
	createTopic(t, f.ctx, client, topic)
	rideID := f.createRide(t)
	id := f.createDriver(t, driver.StatusAvailable)
	must(t, f.locations.Update(f.ctx, id, pickupLat, pickupLng))
	_, err := f.db.ExecContext(f.ctx, "ALTER TABLE rides ADD CONSTRAINT qa_reject_match CHECK (status <> 'matched')")
	must(t, err)
	handler := allocation.NewHandler(f.match).HandleRideRequested
	worker := startConsumer(t, topic, group, handler)
	record := publish(t, f.ctx, client, topic, eventFor(t, rideID))
	select {
	case failure := <-worker:
		if failure == nil {
			t.Fatal("worker stopped without reporting failed allocation")
		}
		t.Logf("worker reported injected write failure: %v", failure)
	case <-time.After(10 * time.Second):
		t.Fatal("worker did not report the injected failure")
	}
	if got := committedOffset(f.ctx, client, group, topic); got > record.Offset {
		t.Errorf("failed message committed at %d; record offset %d", got, record.Offset)
	}
	f.checkRide(t, rideID, booking.StatusPending, "")
	f.checkDriver(t, id, driver.StatusAvailable)
	_, err = f.db.ExecContext(f.ctx, "ALTER TABLE rides DROP CONSTRAINT qa_reject_match")
	must(t, err)
	restarted := startConsumer(t, topic, group, handler)
	waitForCommit(t, client, restarted, topic, group, record.Offset+1)
	f.checkRide(t, rideID, booking.StatusMatched, id)
	f.checkDriver(t, id, driver.StatusReserved)
}

func TestKafkaConsumerGracefulCancellation(t *testing.T) {
	requireIntegration(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client := kafkaClient(t)
	topic, group := newTopicName(), uuid.NewString()
	createTopic(t, ctx, client, topic)
	assigned := make(chan struct{}, 1)
	consumer := kafkaClient(t, kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(func(context.Context, *kgo.Client, map[string][]int32) {
			select {
			case assigned <- struct{}{}:
			default:
			}
		}))
	stopCtx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() {
		done <- kafka.NewEventConsumer(consumer).Run(stopCtx, func(context.Context, *kgo.Record) error {
			return errors.New("unexpected record on empty topic")
		})
	}()
	select {
	case <-assigned:
	case <-ctx.Done():
		t.Fatal("consumer never joined group")
	}
	stop()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("idle consumer returned error on cancellation: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("consumer did not stop after cancellation")
	}
}
