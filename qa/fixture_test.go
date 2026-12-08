package qa

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/jmoiron/sqlx"
	"github.com/nedpals/skylab/internal/allocation"
	"github.com/nedpals/skylab/internal/booking"
	"github.com/nedpals/skylab/internal/driver"
	"github.com/nedpals/skylab/internal/kafka"
	"github.com/nedpals/skylab/internal/outbox"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	postgresURL = "postgres://qa:qa@127.0.0.1:15483/"
	kafkaBroker = "127.0.0.1:19083"
	redisAddr   = "127.0.0.1:16483"
	pickupLat   = 14.55
	pickupLng   = 121.02
)

var redisDB atomic.Int32

type fixture struct {
	ctx        context.Context
	db         *sqlx.DB
	rdb        *redis.Client
	rides      *booking.Repository
	outbox     *outbox.Repository
	drivers    *driver.Repository
	locations  *driver.LocationStore
	allocation *allocation.Repository
	match      *allocation.Service
}

func requireIntegration(t *testing.T) {
	t.Helper()
	if os.Getenv("SKYLAB_QA_INTEGRATION") != "1" {
		t.Skip("start qa/compose.yaml and set SKYLAB_QA_INTEGRATION=1")
	}
}

func testContext(t *testing.T, timeout time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	t.Cleanup(cancel)
	return ctx
}

func newFixture(t *testing.T, useRedis bool) *fixture {
	t.Helper()
	requireIntegration(t)
	ctx := testContext(t, 30*time.Second)
	db := newDatabase(t, ctx)
	migrate(t, ctx, db)
	f := &fixture{
		ctx: ctx, db: db, rides: booking.NewRepository(db), outbox: outbox.NewRepository(db),
		drivers: driver.NewRepository(db), allocation: allocation.NewRepository(db),
	}
	if useRedis {
		// Redis fixed geospatial keys require a dedicated logical database.
		index := 1 + (int(redisDB.Add(1))-1)%15
		f.rdb = redis.NewClient(&redis.Options{Addr: redisAddr, DB: index})
		t.Cleanup(func() { f.rdb.Close() })
		keys, err := f.rdb.DBSize(ctx).Result()
		must(t, err)
		if keys != 0 {
			t.Fatalf("QA Redis database %d is occupied (%d keys)", index, keys)
		}
		t.Cleanup(func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			// This fixture opened an empty, dedicated logical database. Include
			// drivers created via HTTP, whose IDs are assigned by the API.
			keys := []string{"driver_locations"}
			heartbeats := f.rdb.Scan(cleanupCtx, 0, "driver:*:heartbeat", 100).Iterator()
			for heartbeats.Next(cleanupCtx) {
				keys = append(keys, heartbeats.Val())
			}
			if err := heartbeats.Err(); err != nil {
				t.Errorf("list test heartbeats for cleanup: %v", err)
			}
			if err := f.rdb.Del(cleanupCtx, keys...).Err(); err != nil {
				t.Errorf("clean test Redis keys: %v", err)
			}
		})
		f.locations = driver.NewLocationStore(f.rdb)
		f.match = allocation.NewService(f.allocation, f.rides, f.locations)
	}
	return f
}

func newDatabase(t *testing.T, ctx context.Context) *sqlx.DB {
	t.Helper()
	admin, err := sqlx.ConnectContext(ctx, "pgx", postgresURL+"skylab_qa?sslmode=disable")
	must(t, err)
	t.Cleanup(func() { admin.Close() })
	name := "qa_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	quoted := pgx.Identifier{name}.Sanitize()
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+quoted)
	must(t, err)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.ExecContext(cleanupCtx, "DROP DATABASE "+quoted); err != nil {
			t.Errorf("drop test database %s: %v", name, err)
		}
	})
	db, err := sqlx.ConnectContext(ctx, "pgx", postgresURL+name+"?sslmode=disable")
	must(t, err)
	t.Cleanup(func() { db.Close() })
	return db
}

func migrationFiles(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob("../migrations/*.sql")
	must(t, err)
	if len(files) == 0 {
		t.Fatal("no migration files found")
	}
	return files
}

func migrate(t *testing.T, ctx context.Context, db *sqlx.DB) {
	t.Helper()
	for _, file := range migrationFiles(t) {
		up, _ := migrationSQL(t, file)
		if _, err := db.ExecContext(ctx, up); err != nil {
			t.Fatalf("apply %s: %v", file, err)
		}
	}
}

func migrationSQL(t *testing.T, file string) (up, down string) {
	t.Helper()
	data, err := os.ReadFile(file)
	must(t, err)
	up, down, found := strings.Cut(string(data), "-- +goose Down")
	if !found {
		t.Fatalf("migration %s has no Down marker", file)
	}
	return up, down
}

func (f *fixture) createRide(t *testing.T) string {
	t.Helper()
	r, err := f.rides.Create(f.ctx, f.db, pickupLat, pickupLng)
	must(t, err)
	return r.ID.String()
}

func (f *fixture) createDriver(t *testing.T, status driver.DriverStatus) string {
	t.Helper()
	d, err := f.drivers.Create(f.ctx, "QA Driver")
	must(t, err)
	id := d.ID.String()
	_, err = f.db.ExecContext(f.ctx, "UPDATE drivers SET status = $1 WHERE id = $2", status, id)
	must(t, err)
	return id
}

func (f *fixture) checkRide(t *testing.T, id string, status booking.RideStatus, driverID string) {
	t.Helper()
	r, err := f.rides.GetByID(f.ctx, id)
	must(t, err)
	got := ""
	if r.DriverID != nil {
		got = r.DriverID.String()
	}
	if r.Status != status || got != driverID {
		t.Errorf("ride %s: status=%s driver=%q; want status=%s driver=%q", id, r.Status, got, status, driverID)
	}
}

func (f *fixture) checkDriver(t *testing.T, id string, status driver.DriverStatus) {
	t.Helper()
	d, err := f.drivers.GetByID(f.ctx, id)
	must(t, err)
	if d.Status != status {
		t.Errorf("driver %s: status=%s; want %s", id, d.Status, status)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func eventually(t *testing.T, ctx context.Context, condition func() bool, failure func() string) {
	t.Helper()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for !condition() {
		select {
		case <-ctx.Done():
			t.Fatal(failure())
		case <-ticker.C:
		}
	}
}

func kafkaClient(t *testing.T, options ...kgo.Opt) *kgo.Client {
	t.Helper()
	client, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(kafkaBroker)}, options...)...)
	must(t, err)
	t.Cleanup(client.Close)
	return client
}

func createTopic(t *testing.T, ctx context.Context, client *kgo.Client, topic string) {
	t.Helper()
	req := kmsg.NewPtrCreateTopicsRequest()
	req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}}
	response, err := req.RequestWith(ctx, client)
	must(t, err)
	if len(response.Topics) != 1 || response.Topics[0].ErrorCode != 0 {
		t.Fatalf("create topic %s: %+v", topic, response.Topics)
	}
}

func publish(t *testing.T, ctx context.Context, client *kgo.Client, topic string, value []byte, headers ...kgo.RecordHeader) *kgo.Record {
	t.Helper()
	record, err := client.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: value, Headers: headers}).First()
	must(t, err)
	return record
}

func startAllocationConsumer(t *testing.T, topic, group string, handler kafka.HandlerFunc) <-chan error {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(kafkaBroker), kgo.ConsumerGroup(group),
		kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll())
	must(t, err)
	consumer := kafka.NewEventConsumer(client)
	consumer.Middlware(outbox.ValidateEventID)
	consumer.Handle(kafka.Topic(topic), handler)
	return startConsumer(t, client, consumer)
}

func startConsumer(t *testing.T, client *kgo.Client, consumer *kafka.EventConsumer) <-chan error {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		defer close(done)
		err := consumer.Run(ctx)
		client.Close()
		result <- err
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("consumer did not stop within 5 seconds")
		}
	})
	return result
}

func newTopicName() string {
	return fmt.Sprintf("qa.ride.requested.%s", uuid.NewString())
}
