package dnslabel

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

const (
	MaxBytes = 63
	alphabet = "abcdefghijklmnopqrstuvwxyz0123456789-"
	hyphen   = "-"
	dot      = "."
)

var ErrInvalid = errors.New("is not a DNS label of at most " + strconv.Itoa(MaxBytes) + " bytes")

func Check(label string) error {
	if Valid(label) {
		return nil
	}
	return fmt.Errorf("%q %w", label, ErrInvalid)
}

func FirstLabel(hostname string) string {
	first, _, _ := strings.Cut(hostname, dot)
	return strings.ToLower(first)
}

func Valid(label string) bool {
	return label != "" &&
		len(label) <= MaxBytes &&
		strings.Trim(label, alphabet) == "" &&
		!strings.HasPrefix(label, hyphen) &&
		!strings.HasSuffix(label, hyphen)
}
