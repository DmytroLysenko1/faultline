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
	unsupportedEncodingMessage  = "only " + string(identityEncoding) + " and " + string(gzipEncoding) + " content encodings are accepted"
	undecodableMessage          = "request body is not a valid export request"
	noOverride                  = 0
)

var (
	errPathNotFound     = errors.New("request path is not served")
	errMethodNotAllowed = errors.New("request method is not allowed")
)

type httpFailure struct {
	status *status.Status
	code   int
	header http.Header
	report httpReporter
}

type httpRule struct {
	target   error
	status   *status.Status
	override int
	header   http.Header
	report   httpReporter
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
	failure := statusFailure(r.status)
	if r.override != noOverride {
		failure.code = r.override
	}
	maps.Copy(failure.header, r.header)
	failure.report = r.report
	return failure
}

func statusFailure(s *status.Status) httpFailure {
	return httpFailure{
		status: s,
		code:   httpStatusOf(s),
		header: httpHeadersOf(s),
		report: (*httpEvents).alreadyLogged,
	}
}

func httpRules() []httpRule {
	return slices.Concat(routeRules(), negotiationRules(), bodyRules())
}

func routeRules() []httpRule {
	return []httpRule{
		{
			target: errPathNotFound,
			status: status.New(codes.NotFound, pathNotFoundMessage),
			report: refusedAs(refusedPathNotFound),
		},
		{
			target:   errMethodNotAllowed,
			status:   status.New(codes.Unimplemented, methodNotAllowedMessage),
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
			target:   errUnsupportedMediaType,
			status:   status.New(codes.InvalidArgument, unsupportedMediaTypeMessage),
			override: http.StatusUnsupportedMediaType,
			report:   refusedAs(refusedUnsupportedMediaType),
		},
		{
			target:   errUnsupportedEncoding,
			status:   status.New(codes.InvalidArgument, unsupportedEncodingMessage),
			override: http.StatusUnsupportedMediaType,
			report:   refusedAs(refusedUnsupportedEncoding),
		},
		{
			target:   errBodyTooLarge,
			status:   status.New(codes.InvalidArgument, errBodyTooLarge.Error()),
			override: http.StatusRequestEntityTooLarge,
			report:   refusedAs(refusedBodyTooLarge),
		},
	}
}

func bodyRules() []httpRule {
	return []httpRule{
		{
			target: errBadGzip,
			status: status.New(codes.InvalidArgument, errBadGzip.Error()),
			report: refusedAs(refusedBadGzip),
		},
		{
			target: errBodyInterrupted,
			status: status.New(codes.InvalidArgument, errBodyInterrupted.Error()),
			report: (*httpEvents).bodyInterrupted,
		},
		{
			target: decodelimit.ErrTooHeavy,
			status: status.New(codes.InvalidArgument, undecodableMessage),
			report: (*httpEvents).alreadyLogged,
		},
		{
			target: decodelimit.ErrTooDeep,
			status: status.New(codes.InvalidArgument, undecodableMessage),
			report: (*httpEvents).alreadyLogged,
		},
		{
			target: decodelimit.ErrMalformed,
			status: status.New(codes.InvalidArgument, undecodableMessage),
			report: (*httpEvents).alreadyLogged,
		},
	}
}
