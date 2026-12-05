package allocation

import "errors"

var ErrInvalidRide = errors.New("invalid ride")
var ErrNotReserved = errors.New("driver not reserved")
var ErrNoAvailableDrivers = errors.New("no available drivers")
