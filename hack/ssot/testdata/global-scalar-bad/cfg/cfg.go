package cfg

import (
	"regexp"
	"time"
)

var defaultTimeout = 5 * time.Second

var hostPattern = regexp.MustCompile("^[a-z]+$")

func Timeout() time.Duration { return defaultTimeout }

func Host(s string) bool { return hostPattern.MatchString(s) }
