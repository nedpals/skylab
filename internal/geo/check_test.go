package geo_test

import (
	"math"
	"testing"

	"github.com/nedpals/skylab/internal/geo"
)

func TestCoordsIsValid(t *testing.T) {
	for _, tc := range []struct {
		name     string
		lat, lng float64
		want     bool
	}{
		{"zero is a coordinate", 0, 0, true},
		{"normal coordinates", 14.55, 121.02, true},
		{"lower boundaries", -85.05112878, -180, true},
		{"upper boundaries", 85.05112878, 180, true},
		{"latitude outside Redis range", 85.1, 0, false},
		{"longitude outside range", 0, -180.1, false},
		{"nonfinite latitude", math.NaN(), 0, false},
		{"nonfinite longitude", 0, math.Inf(1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := geo.CoordsIsValid(tc.lat, tc.lng); got != tc.want {
				t.Errorf("CoordsIsValid(%v, %v) = %v; want %v", tc.lat, tc.lng, got, tc.want)
			}
		})
	}
}
