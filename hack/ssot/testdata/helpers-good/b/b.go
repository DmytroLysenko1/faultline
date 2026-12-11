package b

import "strings"

func Clean(text string) string {
	return strings.Join(strings.Fields(strings.ToLower(strings.TrimSpace(text))), "-")
}
