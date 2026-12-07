package qa

import (
	"testing"
	"time"
)

func TestMigrationsReverseOnEmptyDatabase(t *testing.T) {
	f := newFixture(t, false)
	files := migrationFiles(t)
	for i := len(files) - 1; i >= 0; i-- {
		_, down := migrationSQL(t, files[i])
		tx, err := f.db.BeginTxx(f.ctx, nil)
		must(t, err)
		if _, err = tx.ExecContext(f.ctx, down); err != nil {
			must(t, tx.Rollback())
			t.Fatalf("reverse %s on empty tables: %v", files[i], err)
		}
		must(t, tx.Commit())
	}
	var tables int
	must(t, f.db.GetContext(f.ctx, &tables, "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public' AND table_name IN ('drivers', 'rides')"))
	if tables != 0 {
		t.Errorf("%d application tables remain after rollback", tables)
	}
}

func TestMigrationUpgradesRideWithLegacyNullStatus(t *testing.T) {
	requireIntegration(t)
	ctx := testContext(t, 10*time.Second)
	db := newDatabase(t, ctx)
	up, _ := migrationSQL(t, "../migrations/20261204092915_init_tables.sql")
	_, err := db.ExecContext(ctx, up)
	must(t, err)
	var rideID string
	must(t, db.GetContext(ctx, &rideID, `
		WITH driver AS (INSERT INTO drivers (name) VALUES ('QA legacy driver') RETURNING id)
		INSERT INTO rides (driver_id, pickup_lat, pickup_lng)
		SELECT id, 14.55, 121.02 FROM driver RETURNING id`))
	up, _ = migrationSQL(t, "../migrations/20261205061622_add_ride_status_check.sql")
	if _, err := db.ExecContext(ctx, up); err != nil {
		t.Fatalf("upgrade rejected a valid original-schema ride with NULL status: %v", err)
	}
	var status string
	must(t, db.GetContext(ctx, &status, "SELECT status FROM rides WHERE id = $1", rideID))
	t.Logf("legacy ride preserved with status %q", status)
}
