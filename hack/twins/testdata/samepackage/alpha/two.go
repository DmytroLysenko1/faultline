package alpha

import "strings"

func upperJoined(values []string) string {
	result := make([]string, 0, len(values))
	for _, value := range values {
		result = append(result, strings.ToUpper(value))
	}
	return strings.Join(result, ",")
}
