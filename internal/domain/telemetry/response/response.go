package response

import (
	"strconv"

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

type grpcCode string

const (
	grpcOK                 grpcCode = "OK"
	grpcCancelled          grpcCode = "CANCELLED"
	grpcNotFound           grpcCode = "NOT_FOUND"
	grpcAlreadyExists      grpcCode = "ALREADY_EXISTS"
	grpcUnknown            grpcCode = "UNKNOWN"
	grpcInvalidArgument    grpcCode = "INVALID_ARGUMENT"
	grpcDeadlineExceeded   grpcCode = "DEADLINE_EXCEEDED"
	grpcPermissionDenied   grpcCode = "PERMISSION_DENIED"
	grpcResourceExhausted  grpcCode = "RESOURCE_EXHAUSTED"
	grpcFailedPrecondition grpcCode = "FAILED_PRECONDITION"
	grpcAborted            grpcCode = "ABORTED"
	grpcOutOfRange         grpcCode = "OUT_OF_RANGE"
	grpcUnimplemented      grpcCode = "UNIMPLEMENTED"
	grpcInternal           grpcCode = "INTERNAL"
	grpcUnavailable        grpcCode = "UNAVAILABLE"
	grpcDataLoss           grpcCode = "DATA_LOSS"
	grpcUnauthenticated    grpcCode = "UNAUTHENTICATED"
)

const (
	grpcNumberOK            = "0"
	grpcNumberCancelled     = "1"
	grpcNumberNotFound      = "5"
	grpcNumberAlreadyExists = "6"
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
	case a.RPCResponseStatusCode != "" && protocol == operation.ProtocolRPC:
		return grpcCode(a.RPCResponseStatusCode).failed(), true
	case a.RPCResponseStatusCode != "":
		return grpcCodeOf(a.RPCResponseStatusCode).failed(), true
	case a.RPCGRPCStatusCode != "":
		return deprecatedGRPCFailed(a.RPCGRPCStatusCode)
	}
	return false, false
}

func deprecatedGRPCFailed(raw string) (failed, found bool) {
	if failed, known := grpcCodeOf(raw).verdict(); known {
		return failed, true
	}
	number, err := strconv.Atoi(raw)
	if err != nil {
		return false, false
	}
	return grpcCodeOf(strconv.Itoa(number)).failed(), true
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

func grpcCodeOf(raw string) grpcCode {
	switch raw {
	case grpcNumberOK:
		return grpcOK
	case grpcNumberCancelled:
		return grpcCancelled
	case grpcNumberNotFound:
		return grpcNotFound
	case grpcNumberAlreadyExists:
		return grpcAlreadyExists
	}
	return grpcCode(raw)
}

func (c grpcCode) failed() bool {
	failed, _ := c.verdict()
	return failed
}

func (c grpcCode) verdict() (failed, known bool) {
	switch c {
	case grpcOK, grpcCancelled, grpcNotFound, grpcAlreadyExists:
		return false, true
	case grpcUnknown, grpcInvalidArgument, grpcDeadlineExceeded, grpcPermissionDenied,
		grpcResourceExhausted, grpcFailedPrecondition, grpcAborted, grpcOutOfRange,
		grpcUnimplemented, grpcInternal, grpcUnavailable, grpcDataLoss,
		grpcUnauthenticated:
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
