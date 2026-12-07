package qa

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nedpals/skylab/internal/booking"
	"github.com/nedpals/skylab/internal/driver"
)

func TestKubernetesHTTPAllocationSmoke(t *testing.T) {
	baseURL := os.Getenv("SKYLAB_QA_K8S_URL")
	if baseURL == "" {
		t.Skip("set SKYLAB_QA_K8S_URL to the port-forward URL for the isolated QA namespace")
	}
	runHTTPAllocation(t, baseURL)
}

func runHTTPAllocation(t *testing.T, baseURL string) {
	t.Helper()
	ctx := testContext(t, 20*time.Second)
	client := &http.Client{Timeout: 2 * time.Second}
	call := func(method, path, body string) (int, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, baseURL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		must(t, err)
		return resp.StatusCode, raw
	}
	expect := func(method, path, body string, want int) []byte {
		t.Helper()
		code, raw := call(method, path, body)
		if code != want {
			t.Fatalf("%s %s: status=%d body=%q; want %d", method, path, code, raw, want)
		}
		return raw
	}
	if body := expect("GET", "/healthz", "", 200); string(body) != "ok" {
		t.Fatalf("health body=%q; want ok", body)
	}
	getDriver := func(name string) driver.Driver {
		t.Helper()
		var page struct{ Data []driver.Driver }
		must(t, json.Unmarshal(expect("GET", "/api/v1/drivers", "", 200), &page))
		for _, d := range page.Data {
			if d.Name == name {
				return d
			}
		}
		t.Fatalf("driver %s missing from list", name)
		return driver.Driver{}
	}
	driverName := "QA " + uuid.NewString()
	expect("POST", "/api/v1/drivers", fmt.Sprintf(`{"name":%q}`, driverName), 201)
	d := getDriver(driverName)
	if d.Status != driver.StatusOffline {
		t.Fatalf("new driver state=%s; want offline", d.Status)
	}
	expect("PATCH", "/api/v1/drivers/"+d.ID.String()+"/location", goodPosition, 200)
	if status := getDriver(driverName).Status; status != driver.StatusAvailable {
		t.Fatalf("driver state after location update=%s; want available", status)
	}
	var created struct {
		RideID uuid.UUID `json:"ride_id"`
	}
	must(t, json.Unmarshal(expect("POST", "/api/v1/rides", goodPickup, 201), &created))
	if created.RideID == uuid.Nil {
		t.Fatal("booking response has no ride ID")
	}
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var ride booking.Ride
	eventually(t, waitCtx, func() bool {
		must(t, json.Unmarshal(expect("GET", "/api/v1/rides/"+created.RideID.String(), "", 200), &ride))
		return ride.Status != booking.StatusPending
	}, func() string { return fmt.Sprintf("ride %s stayed %s", created.RideID, ride.Status) })
	if ride.Status != booking.StatusMatched || ride.DriverID == nil || *ride.DriverID != d.ID {
		t.Errorf("ride %s: status=%s driver=%v; want matched driver=%s", created.RideID, ride.Status, ride.DriverID, d.ID)
	}
	if status := getDriver(driverName).Status; status != driver.StatusReserved {
		t.Errorf("matched driver state=%s; want reserved", status)
	}
	t.Logf("API persisted ride %s as %s and driver %s as %s", ride.ID, ride.Status, d.ID, getDriver(driverName).Status)
}
