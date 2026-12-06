package dnslabel

import "strings"

const (
	MaxBytes = 63
	alphabet = "abcdefghijklmnopqrstuvwxyz0123456789-"
	hyphen   = "-"
)

func Valid(label string) bool {
	return label != "" &&
		len(label) <= MaxBytes &&
		strings.Trim(label, alphabet) == "" &&
		!strings.HasPrefix(label, hyphen) &&
		!strings.HasSuffix(label, hyphen)
}
