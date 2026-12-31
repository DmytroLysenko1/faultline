package otlp

import (
	"errors"
	"maps"
	"net/http"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/decodelimit"
)

const (
	pathNotFoundMessage         = "only " + string(tracesPath) + " is served"
	methodNotAllowedMessage     = "only " + http.MethodPost + " is allowed"
	unsupportedMediaTypeMessage = "only " + string(protobufMediaType) + " is accepted"
	unsupportedEncodingMessage  = "only " + servedEncodings + " content encodings are accepted"
	undecodableMessage          = "request body is not a valid export request"
	noOverride                  = 0
)

var (
	errPathNotFound     = errors.New("request path is not served")
	errMethodNotAllowed = errors.New("request method is not allowed")
)

type httpFailure struct {
	status     *status.Status
	code       int
	header     http.Header
	drainsBody bool
	report     httpReporter
}

type httpRule struct {
	target     error
	code       codes.Code
	message    string
	override   int
	header     http.Header
	drainsBody bool
	report     httpReporter
}

func httpFailureOf(err error) (httpFailure, bool) {
	for _, rule := range httpRules() {
		if errors.Is(err, rule.target) {
			return rule.failure(), true
		}
	}
	return httpFailure{}, false
}

func (r httpRule) failure() httpFailure {
	failure := statusFailure(status.New(r.code, r.message))
	if r.override != noOverride {
		failure.code = r.override
	}
	maps.Copy(failure.header, r.header)
	failure.drainsBody = r.drainsBody
	failure.report = r.report
	return failure
}

func statusFailure(s *status.Status) httpFailure {
	code := httpStatusOf(s)
	return httpFailure{
		status:     s,
		code:       code,
		header:     httpHeadersOf(s),
		drainsBody: code == http.StatusTooManyRequests,
		report:     (*httpEvents).alreadyLogged,
	}
}

func httpRules() []httpRule {
	return slices.Concat(routeRules(), negotiationRules(), bodyRules(), decodeRules())
}

func routeRules() []httpRule {
	return []httpRule{
		{
			target:  errPathNotFound,
			code:    codes.NotFound,
			message: pathNotFoundMessage,
			report:  refusedAs(refusedPathNotFound),
		},
		{
			target:   errMethodNotAllowed,
			code:     codes.Unimplemented,
			message:  methodNotAllowedMessage,
			override: http.StatusMethodNotAllowed,
			header: http.Header{
				allowHeader.String(): {http.MethodPost},
			},
			report: refusedAs(refusedMethodNotAllowed),
		},
	}
}

func negotiationRules() []httpRule {
	return []httpRule{
		{
			target:     errUnsupportedMediaType,
			code:       codes.InvalidArgument,
			message:    unsupportedMediaTypeMessage,
			override:   http.StatusUnsupportedMediaType,
			drainsBody: true,
			report:     refusedAs(refusedUnsupportedMediaType),
		},
		{
			target:     errUnsupportedEncoding,
			code:       codes.InvalidArgument,
			message:    unsupportedEncodingMessage,
			override:   http.StatusUnsupportedMediaType,
			drainsBody: true,
			report:     refusedAs(refusedUnsupportedEncoding),
		},
		{
			target:     errBodyTooLarge,
			code:       codes.InvalidArgument,
			message:    errBodyTooLarge.Error(),
			override:   http.StatusRequestEntityTooLarge,
			drainsBody: true,
			report:     refusedAs(refusedBodyTooLarge),
		},
	}
}

func bodyRules() []httpRule {
	return []httpRule{
		{
			target:     errBadGzip,
			code:       codes.InvalidArgument,
			message:    errBadGzip.Error(),
			drainsBody: true,
			report:     refusedAs(refusedBadGzip),
		},
		{
			target:  errBodyInterrupted,
			code:    codes.InvalidArgument,
			message: errBodyInterrupted.Error(),
			report:  (*httpEvents).bodyInterrupted,
		},
	}
}

func decodeRules() []httpRule {
	return []httpRule{
		{
			target:  decodelimit.ErrTooHeavy,
			code:    codes.InvalidArgument,
			message: undecodableMessage,
			report:  (*httpEvents).alreadyLogged,
		},
		{
			target:  decodelimit.ErrTooDeep,
			code:    codes.InvalidArgument,
			message: undecodableMessage,
			report:  (*httpEvents).alreadyLogged,
		},
		{
			target:  decodelimit.ErrMalformed,
			code:    codes.InvalidArgument,
			message: undecodableMessage,
			report:  (*httpEvents).alreadyLogged,
		},
	}
}
