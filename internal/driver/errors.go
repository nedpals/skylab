package driver

import "errors"

var ErrNotFound = errors.New("driver not found")
var ErrInvalidName = errors.New("invalid driver name")
