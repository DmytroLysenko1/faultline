package a

import "errors"

var ErrLimit = errors.New("the receive limit must be positive")
