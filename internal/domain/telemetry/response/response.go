package response

import (
	"strconv"
	"strings"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
)

const (
	attrRPCResponseStatusCode  = "rpc.response.status_code"
	attrRPCGRPCStatusCode      = "rpc.grpc.status_code"
	attrHTTPResponseStatusCode = "http.response.status_code"
	attrHTTPStatusCode         = "http.status_code"
	attrErrorType              = "error.type"
	attrDBSystemName           = "db.system.name"
	attrDBSystem               = "db.system"
	attrMessagingSystem        = "messaging.system"

	minHTTPServerErrorCode = 500
)

const (
	grpcOK, grpcOKNumber                                 = "OK", "0"
	grpcCancelled, grpcCancelledNumber                   = "CANCELLED", "1"
	grpcUnknown, grpcUnknownNumber                       = "UNKNOWN", "2"
	grpcInvalidArgument, grpcInvalidArgumentNumber       = "INVALID_ARGUMENT", "3"
	grpcDeadlineExceeded, grpcDeadlineExceededNumber     = "DEADLINE_EXCEEDED", "4"
	grpcNotFound, grpcNotFoundNumber                     = "NOT_FOUND", "5"
	grpcAlreadyExists, grpcAlreadyExistsNumber           = "ALREADY_EXISTS", "6"
	grpcPermissionDenied, grpcPermissionDeniedNumber     = "PERMISSION_DENIED", "7"
	grpcResourceExhausted, grpcResourceExhaustedNumber   = "RESOURCE_EXHAUSTED", "8"
	grpcFailedPrecondition, grpcFailedPreconditionNumber = "FAILED_PRECONDITION", "9"
	grpcAborted, grpcAbortedNumber                       = "ABORTED", "10"
	grpcOutOfRange, grpcOutOfRangeNumber                 = "OUT_OF_RANGE", "11"
	grpcUnimplemented, grpcUnimplementedNumber           = "UNIMPLEMENTED", "12"
	grpcInternal, grpcInternalNumber                     = "INTERNAL", "13"
	grpcUnavailable, grpcUnavailableNumber               = "UNAVAILABLE", "14"
	grpcDataLoss, grpcDataLossNumber                     = "DATA_LOSS", "15"
	grpcUnauthenticated, grpcUnauthenticatedNumber       = "UNAUTHENTICATED", "16"
)

const (
	decimalDigits = "0123456789"
	decimalBase   = 10
	maxIntDigits  = 20
)

type Attributes struct {
	RPCResponseStatusCode  string
	RPCGRPCStatusCode      string
	HTTPResponseStatusCode string
	HTTPStatusCode         string
	ErrorType              string
	DBSystemName           string
	DBSystem               string
	MessagingSystem        string
}

func (a *Attributes) Set(key, value string) bool {
	field := a.field(key)
	if field == nil {
		return false
	}
	*field = value
	return true
}

func (a *Attributes) field(key string) *string {
	switch key {
	case attrRPCResponseStatusCode:
		return &a.RPCResponseStatusCode
	case attrRPCGRPCStatusCode:
		return &a.RPCGRPCStatusCode
	case attrHTTPResponseStatusCode:
		return &a.HTTPResponseStatusCode
	case attrHTTPStatusCode:
		return &a.HTTPStatusCode
	}
	return a.contextField(key)
}

func (a *Attributes) contextField(key string) *string {
	switch key {
	case attrErrorType:
		return &a.ErrorType
	case attrDBSystemName:
		return &a.DBSystemName
	case attrDBSystem:
		return &a.DBSystem
	case attrMessagingSystem:
		return &a.MessagingSystem
	}
	return nil
}

func (a *Attributes) Failed(protocol operation.Protocol, statusError bool) bool {
	if failed, found := a.rpcFailed(protocol); found {
		return failed
	}
	if failed, found := a.httpFailed(); found {
		return failed
	}
	if a.ErrorType != "" {
		return true
	}
	return statusError
}

func (a *Attributes) rpcFailed(protocol operation.Protocol) (failed, found bool) {
	switch {
	case a.RPCResponseStatusCode != "":
		return responseCodeFailed(protocol, a.RPCResponseStatusCode), true
	case a.RPCGRPCStatusCode != "":
		return deprecatedGRPCFailed(a.RPCGRPCStatusCode)
	}
	return false, false
}

func responseCodeFailed(protocol operation.Protocol, code string) bool {
	if protocol != operation.ProtocolGRPC && strings.Contains(decimalDigits, code[:1]) {
		return true
	}
	failed, _ := grpcVerdict(code)
	return failed
}

func deprecatedGRPCFailed(code string) (failed, found bool) {
	if failed, known := grpcVerdict(code); known {
		return failed, true
	}
	number, err := strconv.Atoi(code)
	if err != nil {
		return false, false
	}
	var digits [maxIntDigits]byte
	failed, _ = grpcVerdict(string(strconv.AppendInt(digits[:0], int64(number), decimalBase)))
	return failed, true
}

func (a *Attributes) httpFailed() (failed, found bool) {
	for _, raw := range [...]string{
		a.HTTPResponseStatusCode,
		a.HTTPStatusCode,
	} {
		if raw == "" {
			continue
		}
		code, err := strconv.Atoi(raw)
		if err == nil {
			return code >= minHTTPServerErrorCode, true
		}
	}
	return false, false
}

func grpcVerdict(code string) (failed, known bool) {
	switch code {
	case grpcOK, grpcOKNumber,
		grpcCancelled, grpcCancelledNumber,
		grpcNotFound, grpcNotFoundNumber,
		grpcAlreadyExists, grpcAlreadyExistsNumber:
		return false, true
	case grpcUnknown, grpcUnknownNumber,
		grpcInvalidArgument, grpcInvalidArgumentNumber,
		grpcDeadlineExceeded, grpcDeadlineExceededNumber,
		grpcPermissionDenied, grpcPermissionDeniedNumber,
		grpcResourceExhausted, grpcResourceExhaustedNumber,
		grpcFailedPrecondition, grpcFailedPreconditionNumber,
		grpcAborted, grpcAbortedNumber,
		grpcOutOfRange, grpcOutOfRangeNumber,
		grpcUnimplemented, grpcUnimplementedNumber,
		grpcInternal, grpcInternalNumber,
		grpcUnavailable, grpcUnavailableNumber,
		grpcDataLoss, grpcDataLossNumber,
		grpcUnauthenticated, grpcUnauthenticatedNumber:
		return true, true
	}
	return true, false
}

func (a *Attributes) CallsExternalSystem() bool {
	return a.DBSystemName != "" || a.DBSystem != "" || a.MessagingSystem != ""
}

func Relevant(key string) bool {
	var probe Attributes
	return probe.field(key) != nil
}
