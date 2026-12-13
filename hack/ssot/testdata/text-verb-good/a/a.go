package a

import "errors"

var ErrLimit = errors.New("the send window must be positive")
