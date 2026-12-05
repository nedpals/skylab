package geo

import (
	"errors"
	"math"
)

var ErrInvalidLocation = errors.New("invalid location")

func CoordsIsValid(lat, lng float64) bool {
	if math.IsNaN(lat) || math.IsNaN(lng) ||
		lat < -85.05112878 || lat > 85.05112878 ||
		lng < -180 || lng > 180 {
		return false
	}

	return true
}
