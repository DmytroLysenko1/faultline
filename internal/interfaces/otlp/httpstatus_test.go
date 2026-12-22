package otlp

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

const grpcCodeCount codes.Code = 17

type httpAnswer struct {
	Status          int
	RetryAfter      string
	WWWAuthenticate string
}

func answerOf(s *status.Status) httpAnswer {
	header := httpHeadersOf(s)
	return httpAnswer{
		Status:          httpStatusOf(s),
		RetryAfter:      header.Get("Retry-After"),
		WWWAuthenticate: header.Get("WWW-Authenticate"),
	}
}

func TestHTTPStatusOfEveryCode(t *testing.T) {
	want := map[codes.Code]int{
		codes.OK:                 200,
		codes.Canceled:           503,
		codes.Unknown:            500,
		codes.InvalidArgument:    400,
		codes.DeadlineExceeded:   504,
		codes.NotFound:           404,
		codes.AlreadyExists:      400,
		codes.PermissionDenied:   403,
		codes.ResourceExhausted:  429,
		codes.FailedPrecondition: 400,
		codes.Aborted:            503,
		codes.OutOfRange:         400,
		codes.Unimplemented:      501,
		codes.Internal:           500,
		codes.Unavailable:        503,
		codes.DataLoss:           503,
		codes.Unauthenticated:    401,
	}
	got := make(map[codes.Code]int, len(want))
	for code := range grpcCodeCount {
		got[code] = httpStatusOf(status.New(code, "refused"))
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("HTTP status of every gRPC code (-want +got):\n%s", diff)
	}
	if outside := httpStatusOf(status.New(grpcCodeCount, "refused")); outside != 500 {
		t.Errorf("HTTP status of the unknown code 17 = %d, want 500", outside)
	}
}

func TestOnlyOTLPRetryableCodesAnswerARetryableHTTPStatus(t *testing.T) {
	retryableExceptOutOfRange := map[codes.Code]bool{
		codes.Canceled:          true,
		codes.DeadlineExceeded:  true,
		codes.ResourceExhausted: true,
		codes.Aborted:           true,
		codes.Unavailable:       true,
		codes.DataLoss:          true,
	}
	retryableHTTP := map[int]bool{
		429: true,
		503: true,
		504: true,
	}
	for code := range grpcCodeCount {
		answered := httpStatusOf(status.New(code, "refused"))
		if retryableHTTP[answered] != retryableExceptOutOfRange[code] {
			t.Errorf("%s answers %d: retryable over HTTP %t, over OTLP gRPC %t", code, answered, retryableHTTP[answered], retryableExceptOutOfRange[code])
		}
	}
}

func withRetryDelay(t *testing.T, code codes.Code, delay time.Duration) *status.Status {
	t.Helper()
	detailed, err := status.New(code, "retry").WithDetails(&errdetails.RetryInfo{
		RetryDelay: durationpb.New(delay),
	})
	if err != nil {
		t.Fatalf("attach RetryInfo: %v", err)
	}
	return detailed
}

func TestRetryAfterComesOnlyFromAPositiveRetryDelay(t *testing.T) {
	tests := []struct {
		name   string
		status *status.Status
		want   httpAnswer
	}{
		{
			name:   "a second of RetryInfo",
			status: withRetryDelay(t, codes.ResourceExhausted, time.Second),
			want: httpAnswer{
				Status:     429,
				RetryAfter: "1",
			},
		},
		{
			name:   "a part of a second rounds up",
			status: withRetryDelay(t, codes.Unavailable, 4500*time.Millisecond),
			want: httpAnswer{
				Status:     503,
				RetryAfter: "5",
			},
		},
		{
			name:   "a zero delay sends no header",
			status: withRetryDelay(t, codes.ResourceExhausted, 0),
			want: httpAnswer{
				Status: 429,
			},
		},
		{
			name:   "no RetryInfo sends no header",
			status: status.New(codes.Unavailable, "down"),
			want: httpAnswer{
				Status: 503,
			},
		},
		{
			name:   "a refused token is challenged for a bearer",
			status: status.New(codes.Unauthenticated, "rejected"),
			want: httpAnswer{
				Status:          401,
				WWWAuthenticate: "Bearer",
			},
		},
		{
			name:   "a permission refusal is not challenged",
			status: status.New(codes.PermissionDenied, "denied"),
			want: httpAnswer{
				Status: 403,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, answerOf(tt.status)); diff != "" {
				t.Errorf("HTTP answer (-want +got):\n%s", diff)
			}
		})
	}
}

func everyRuledStatus() []*status.Status {
	var ruled []*status.Status
	for _, rule := range failureRules() {
		ruled = append(ruled, rule.status(rule.target))
	}
	for _, rule := range authRules() {
		ruled = append(ruled, rule.status())
	}
	for _, rule := range admissionRules() {
		ruled = append(ruled, rule.status())
	}
	return ruled
}

func TestNoRuleAnswersOutOfRangeOrResourceExhaustedWithoutRetryInfo(t *testing.T) {
	for _, ruled := range everyRuledStatus() {
		if ruled.Code() == codes.OutOfRange {
			t.Errorf("a rule answers OutOfRange (%q), which OTLP retries but HTTP answers 400", ruled.Message())
		}
		if ruled.Code() == codes.ResourceExhausted && retryDelayOf(ruled) <= 0 {
			t.Errorf("a rule answers ResourceExhausted without RetryInfo (%q), which OTLP does not retry", ruled.Message())
		}
	}
	if len(everyRuledStatus()) == 0 {
		t.Fatalf("no rules were checked")
	}
}
