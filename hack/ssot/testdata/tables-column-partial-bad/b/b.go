package b

import "ex/a"

func retryable() map[a.Reason]bool {
	return map[a.Reason]bool{
		a.Timeout: true,
		a.Refused: true,
	}
}

func Retry(reason a.Reason) bool {
	return retryable()[reason]
}
