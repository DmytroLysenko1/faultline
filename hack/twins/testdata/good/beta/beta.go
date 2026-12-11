package beta

import "strings"

func joinUpper(parts []string) string {
	upper := make([]string, 0, len(parts))
	for _, part := range parts {
		upper = append(upper, strings.ToLower(part))
	}
	return strings.Join(upper, ";")
}
