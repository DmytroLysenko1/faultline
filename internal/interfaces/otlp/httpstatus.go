package otlp

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/bearer"
)

const codeCount = codes.Unauthenticated + 1

type httpHeader string

const (
	retryAfterHeader      httpHeader = "Retry-After"
	authenticateHeader    httpHeader = "WWW-Authenticate"
	contentTypeHeader     httpHeader = "Content-Type"
	contentEncodingHeader httpHeader = "Content-Encoding"
	contentLengthHeader   httpHeader = "Content-Length"
	expectHeader          httpHeader = "Expect"
	allowHeader           httpHeader = "Allow"
	connectionHeader      httpHeader = "Connection"
)

const (
	decimalBase     = 10
	closeConnection = "close"
)

func (h httpHeader) String() string {
	return string(h)
}

type httpStatusTable [codeCount]int

func httpStatuses() httpStatusTable {
	return httpStatusTable{
		codes.OK:                 http.StatusOK,
		codes.Canceled:           http.StatusServiceUnavailable,
		codes.Unknown:            http.StatusInternalServerError,
		codes.InvalidArgument:    http.StatusBadRequest,
		codes.DeadlineExceeded:   http.StatusGatewayTimeout,
		codes.NotFound:           http.StatusNotFound,
		codes.AlreadyExists:      http.StatusBadRequest,
		codes.PermissionDenied:   http.StatusForbidden,
		codes.ResourceExhausted:  http.StatusTooManyRequests,
		codes.FailedPrecondition: http.StatusBadRequest,
		codes.Aborted:            http.StatusServiceUnavailable,
		codes.OutOfRange:         http.StatusBadRequest,
		codes.Unimplemented:      http.StatusNotImplemented,
		codes.Internal:           http.StatusInternalServerError,
		codes.Unavailable:        http.StatusServiceUnavailable,
		codes.DataLoss:           http.StatusServiceUnavailable,
		codes.Unauthenticated:    http.StatusUnauthorized,
	}
}

func httpStatusOf(s *status.Status) int {
	code := s.Code()
	if code >= codeCount {
		return http.StatusInternalServerError
	}
	return httpStatuses()[code]
}

func httpHeadersOf(s *status.Status) http.Header {
	header := http.Header{}
	if seconds, found := retryAfterOf(s); found {
		header.Set(retryAfterHeader.String(), seconds)
	}
	if s.Code() == codes.Unauthenticated {
		header.Set(authenticateHeader.String(), strings.TrimSpace(bearer.Scheme))
	}
	return header
}

func retryAfterOf(s *status.Status) (string, bool) {
	delay := retryDelayOf(s)
	if delay <= 0 {
		return "", false
	}
	seconds := (delay + time.Second - 1) / time.Second
	return strconv.FormatInt(int64(seconds), decimalBase), true
}

func retryDelayOf(s *status.Status) time.Duration {
	for _, detail := range s.Details() {
		if info, found := detail.(*errdetails.RetryInfo); found {
			return info.GetRetryDelay().AsDuration()
		}
	}
	return 0
}
