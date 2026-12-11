package alpha

import "strings"

func joinUpper(parts []string) string {
	upper := make([]string, 0, len(parts))
	for _, part := range parts {
		upper = append(upper, strings.ToUpper(part))
	}
	return strings.Join(upper, ",")
}
