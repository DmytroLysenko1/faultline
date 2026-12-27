package response_test

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/response"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
)

func TestFailed(t *testing.T) {
	type args struct {
		Attributes  map[string]string
		StatusError bool
	}
	tests := []struct {
		Name    string
		Args    args
		Want    bool
		WantErr error
	}{
		{
			Name: "nothing set",
			Args: args{},
			Want: false,
		},
		{
			Name: "status ERROR only",
			Args: args{
				StatusError: true,
			},
			Want: true,
		},
		{
			Name: "error.type only",
			Args: args{
				Attributes: map[string]string{
					"error.type": "connection refused",
				},
			},
			Want: true,
		},
		{
			Name: "gRPC OK by name",
			Args: args{
				Attributes: map[string]string{
					"rpc.response.status_code": "OK",
				},
			},
			Want: false,
		},
		{
			Name: "gRPC NOT_FOUND by name",
			Args: args{
				Attributes: map[string]string{
					"rpc.response.status_code": "NOT_FOUND",
				},
			},
			Want: false,
		},
		{
			Name: "gRPC ALREADY_EXISTS by name",
			Args: args{
				Attributes: map[string]string{
					"rpc.response.status_code": "ALREADY_EXISTS",
				},
			},
			Want: false,
		},
		{
			Name: "gRPC CANCELLED by name",
			Args: args{
				Attributes: map[string]string{
					"rpc.response.status_code": "CANCELLED",
				},
			},
			Want: false,
		},
		{
			Name: "gRPC UNAVAILABLE by name",
			Args: args{
				Attributes: map[string]string{
					"rpc.response.status_code": "UNAVAILABLE",
				},
			},
			Want: true,
		},
		{
			Name: "gRPC DEADLINE_EXCEEDED by name",
			Args: args{
				Attributes: map[string]string{
					"rpc.response.status_code": "DEADLINE_EXCEEDED",
				},
			},
			Want: true,
		},
		{
			Name: "legacy gRPC 0",
			Args: args{
				Attributes: map[string]string{
					"rpc.grpc.status_code": "0",
				},
			},
			Want: false,
		},
		{
			Name: "legacy gRPC 1 CANCELLED",
			Args: args{
				Attributes: map[string]string{
					"rpc.grpc.status_code": "1",
				},
			},
			Want: false,
		},
		{
			Name: "legacy gRPC 5 NOT_FOUND",
			Args: args{
				Attributes: map[string]string{
					"rpc.grpc.status_code": "5",
				},
			},
			Want: false,
		},
		{
			Name: "legacy gRPC 6 ALREADY_EXISTS",
			Args: args{
				Attributes: map[string]string{
					"rpc.grpc.status_code": "6",
				},
			},
			Want: false,
		},
		{
			Name: "legacy gRPC 14 UNAVAILABLE",
			Args: args{
				Attributes: map[string]string{
					"rpc.grpc.status_code": "14",
				},
			},
			Want: true,
		},
		{
			Name: "NOT_FOUND code wins over error.type NOT_FOUND",
			Args: args{
				Attributes: map[string]string{
					"rpc.response.status_code": "NOT_FOUND",
					"error.type":               "NOT_FOUND",
				},
			},
			Want: false,
		},
		{
			Name: "gRPC code wins over HTTP code",
			Args: args{
				Attributes: map[string]string{
					"rpc.response.status_code":  "OK",
					"http.response.status_code": "503",
				},
			},
			Want: false,
		},
		{
			Name: "HTTP 404",
			Args: args{
				Attributes: map[string]string{
					"http.response.status_code": "404",
				},
			},
			Want: false,
		},
		{
			Name: "HTTP 499",
			Args: args{
				Attributes: map[string]string{
					"http.response.status_code": "499",
				},
			},
			Want: false,
		},
		{
			Name: "HTTP 500",
			Args: args{
				Attributes: map[string]string{
					"http.response.status_code": "500",
				},
			},
			Want: true,
		},
		{
			Name: "HTTP 503",
			Args: args{
				Attributes: map[string]string{
					"http.response.status_code": "503",
				},
			},
			Want: true,
		},
		{
			Name: "legacy HTTP 503",
			Args: args{
				Attributes: map[string]string{
					"http.status_code": "503",
				},
			},
			Want: true,
		},
		{
			Name: "non-numeric HTTP code falls back to legacy",
			Args: args{
				Attributes: map[string]string{
					"http.response.status_code": "n/a",
					"http.status_code":          "503",
				},
			},
			Want: true,
		},
		{
			Name: "non-numeric HTTP code counts as no code",
			Args: args{
				Attributes: map[string]string{
					"http.response.status_code": "n/a",
				},
				StatusError: true,
			},
			Want: true,
		},
		{
			Name: "code wins over status ERROR",
			Args: args{
				Attributes: map[string]string{
					"http.response.status_code": "404",
				},
				StatusError: true,
			},
			Want: false,
		},
		{
			Name: "error.type ignored when a code is present",
			Args: args{
				Attributes: map[string]string{
					"http.response.status_code": "200",
					"error.type":                "timeout",
				},
			},
			Want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			got := failed(tt.Args.Attributes, tt.Args.StatusError)
			if diff := cmp.Diff(tt.Want, got); diff != "" {
				t.Errorf("Failed mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAGRPCCodeMeansTheSameAsANumberAndAsAWord(t *testing.T) {
	type want struct {
		Response bool
		Legacy   bool
	}
	tests := []struct {
		Name string
		Args []string
		Want want
	}{
		{
			Name: "OK",
			Args: []string{"OK", "0"},
		},
		{
			Name: "CANCELLED",
			Args: []string{"CANCELLED", "1"},
		},
		{
			Name: "NOT_FOUND",
			Args: []string{"NOT_FOUND", "5"},
		},
		{
			Name: "ALREADY_EXISTS",
			Args: []string{"ALREADY_EXISTS", "6"},
		},
		{
			Name: "UNKNOWN",
			Args: []string{"UNKNOWN", "2"},
			Want: want{
				Response: true,
				Legacy:   true,
			},
		},
		{
			Name: "INVALID_ARGUMENT",
			Args: []string{"INVALID_ARGUMENT", "3"},
			Want: want{
				Response: true,
				Legacy:   true,
			},
		},
		{
			Name: "DEADLINE_EXCEEDED",
			Args: []string{"DEADLINE_EXCEEDED", "4"},
			Want: want{
				Response: true,
				Legacy:   true,
			},
		},
		{
			Name: "PERMISSION_DENIED",
			Args: []string{"PERMISSION_DENIED", "7"},
			Want: want{
				Response: true,
				Legacy:   true,
			},
		},
		{
			Name: "RESOURCE_EXHAUSTED",
			Args: []string{"RESOURCE_EXHAUSTED", "8"},
			Want: want{
				Response: true,
				Legacy:   true,
			},
		},
		{
			Name: "FAILED_PRECONDITION",
			Args: []string{"FAILED_PRECONDITION", "9"},
			Want: want{
				Response: true,
				Legacy:   true,
			},
		},
		{
			Name: "ABORTED",
			Args: []string{"ABORTED", "10"},
			Want: want{
				Response: true,
				Legacy:   true,
			},
		},
		{
			Name: "OUT_OF_RANGE",
			Args: []string{"OUT_OF_RANGE", "11"},
			Want: want{
				Response: true,
				Legacy:   true,
			},
		},
		{
			Name: "UNIMPLEMENTED",
			Args: []string{"UNIMPLEMENTED", "12"},
			Want: want{
				Response: true,
				Legacy:   true,
			},
		},
		{
			Name: "INTERNAL",
			Args: []string{"INTERNAL", "13"},
			Want: want{
				Response: true,
				Legacy:   true,
			},
		},
		{
			Name: "UNAVAILABLE",
			Args: []string{"UNAVAILABLE", "14"},
			Want: want{
				Response: true,
				Legacy:   true,
			},
		},
		{
			Name: "DATA_LOSS",
			Args: []string{"DATA_LOSS", "15"},
			Want: want{
				Response: true,
				Legacy:   true,
			},
		},
		{
			Name: "UNAUTHENTICATED",
			Args: []string{"UNAUTHENTICATED", "16"},
			Want: want{
				Response: true,
				Legacy:   true,
			},
		},
		{
			Name: "a number gRPC does not have",
			Args: []string{"17", "-1", "-32602", "99999"},
			Want: want{
				Response: true,
				Legacy:   true,
			},
		},
		{
			Name: "text that is no code",
			Args: []string{"BANANA", "not_found", "5.5", "99999999999999999999", "true"},
			Want: want{
				Response: true,
			},
		},
		{
			Name: "a number with a sign or a leading zero",
			Args: []string{"00", "+5", "05", "-0"},
			Want: want{
				Response: true,
			},
		},
		{
			Name: "an error number with a sign or a leading zero",
			Args: []string{"+14", "014"},
			Want: want{
				Response: true,
				Legacy:   true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			for _, code := range tt.Args {
				got := want{
					Response: failedWith("rpc.response.status_code", code, operation.ProtocolGRPC),
					Legacy:   failedWith("rpc.grpc.status_code", code, operation.ProtocolGRPC),
				}
				if diff := cmp.Diff(tt.Want, got); diff != "" {
					t.Errorf("code %q failed (-want +got):\n%s", code, diff)
				}
			}
		})
	}
}

func TestTextThatIsNoCodeInTheDeprecatedAttributeLeavesTheDecisionToTheRest(t *testing.T) {
	type args struct {
		Code        string
		HTTP        string
		ErrorType   string
		StatusError bool
	}
	tests := []struct {
		Name string
		Args args
		Want bool
	}{
		{
			Name: "a good HTTP code",
			Args: args{
				Code:        "n/a",
				HTTP:        "200",
				StatusError: true,
			},
		},
		{
			Name: "a bad HTTP code",
			Args: args{
				Code: "n/a",
				HTTP: "503",
			},
			Want: true,
		},
		{
			Name: "an error type",
			Args: args{
				Code:      "n/a",
				ErrorType: "timeout",
			},
			Want: true,
		},
		{
			Name: "a span status of error",
			Args: args{
				Code:        "n/a",
				StatusError: true,
			},
			Want: true,
		},
		{
			Name: "nothing else",
			Args: args{
				Code: "n/a",
			},
		},
		{
			Name: "a known word decides before the rest",
			Args: args{
				Code:        "NOT_FOUND",
				HTTP:        "503",
				ErrorType:   "timeout",
				StatusError: true,
			},
		},
		{
			Name: "a known error word decides before the rest",
			Args: args{
				Code: "UNAVAILABLE",
				HTTP: "200",
			},
			Want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			attributes := response.Attributes{
				RPCGRPCStatusCode:      tt.Args.Code,
				HTTPResponseStatusCode: tt.Args.HTTP,
				ErrorType:              tt.Args.ErrorType,
			}
			if diff := cmp.Diff(tt.Want, attributes.Failed(operation.ProtocolGRPC, tt.Args.StatusError)); diff != "" {
				t.Errorf("Failed mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestANumberIsAGRPCCodeOnlyInAGRPCCall(t *testing.T) {
	type want struct {
		NumberFailed bool
		WordFailed   bool
		LegacyFailed bool
	}
	tests := []struct {
		Name string
		Args operation.Protocol
		Want want
	}{
		{
			Name: "a gRPC call",
			Args: operation.ProtocolGRPC,
		},
		{
			Name: "a call of another RPC system",
			Args: operation.ProtocolRPC,
			Want: want{
				NumberFailed: true,
			},
		},
		{
			Name: "a call named by its HTTP route",
			Args: operation.ProtocolHTTP,
			Want: want{
				NumberFailed: true,
			},
		},
		{
			Name: "a call without a name",
			Args: operation.ProtocolUnspecified,
			Want: want{
				NumberFailed: true,
			},
		},
	}
	benign := map[string]string{
		"0": "OK",
		"1": "CANCELLED",
		"5": "NOT_FOUND",
		"6": "ALREADY_EXISTS",
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			for number, word := range benign {
				got := want{
					NumberFailed: failedWith("rpc.response.status_code", number, tt.Args),
					WordFailed:   failedWith("rpc.response.status_code", word, tt.Args),
					LegacyFailed: failedWith("rpc.grpc.status_code", number, tt.Args),
				}
				if diff := cmp.Diff(tt.Want, got); diff != "" {
					t.Errorf("code %s, %s (-want +got):\n%s", number, word, diff)
				}
			}
		})
	}
}

func TestACallWithoutACodeIsJudgedByTheRest(t *testing.T) {
	for _, protocol := range []operation.Protocol{
		operation.ProtocolUnspecified,
		operation.ProtocolHTTP,
		operation.ProtocolGRPC,
		operation.ProtocolRPC,
	} {
		var attributes response.Attributes
		got := []bool{
			attributes.Failed(protocol, false),
			attributes.Failed(protocol, true),
		}
		if diff := cmp.Diff([]bool{false, true}, got); diff != "" {
			t.Errorf("protocol %d: failed without and with a span status of error (-want +got):\n%s", protocol, diff)
		}
	}
}

func TestCallsExternalSystem(t *testing.T) {
	tests := []struct {
		Name    string
		Args    map[string]string
		Want    bool
		WantErr error
	}{
		{
			Name: "no attributes",
			Args: nil,
			Want: false,
		},
		{
			Name: "db.system.name",
			Args: map[string]string{
				"db.system.name": "postgresql",
			},
			Want: true,
		},
		{
			Name: "legacy db.system",
			Args: map[string]string{
				"db.system": "redis",
			},
			Want: true,
		},
		{
			Name: "messaging.system",
			Args: map[string]string{
				"messaging.system": "kafka",
			},
			Want: true,
		},
		{
			Name: "empty value is absent",
			Args: map[string]string{
				"db.system.name": "",
			},
			Want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			if diff := cmp.Diff(tt.Want, callsExternalSystem(tt.Args)); diff != "" {
				t.Errorf("CallsExternalSystem mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestFailedDoesNotAllocate(t *testing.T) {
	const runs = 100
	tests := []struct {
		Name string
		Args map[string]string
	}{
		{
			Name: "no response code attributes",
			Args: map[string]string{
				"service.version": "1.0.0",
			},
		},
		{
			Name: "the first gRPC number in the current attribute",
			Args: map[string]string{
				"rpc.response.status_code": "0",
			},
		},
		{
			Name: "the first gRPC number in the deprecated attribute",
			Args: map[string]string{
				"rpc.grpc.status_code": "0",
			},
		},
		{
			Name: "the last gRPC number in the current attribute",
			Args: map[string]string{
				"rpc.response.status_code": "16",
			},
		},
		{
			Name: "the last gRPC number in the deprecated attribute",
			Args: map[string]string{
				"rpc.grpc.status_code": "16",
			},
		},
		{
			Name: "a number gRPC does not have in the current attribute",
			Args: map[string]string{
				"rpc.response.status_code": "17",
			},
		},
		{
			Name: "a number gRPC does not have in the deprecated attribute",
			Args: map[string]string{
				"rpc.grpc.status_code": "17",
			},
		},
		{
			Name: "a number of three digits in the current attribute",
			Args: map[string]string{
				"rpc.response.status_code": "100",
			},
		},
		{
			Name: "a number of three digits in the deprecated attribute",
			Args: map[string]string{
				"rpc.grpc.status_code": "100",
			},
		},
		{
			Name: "a long number in the current attribute",
			Args: map[string]string{
				"rpc.response.status_code": "99999",
			},
		},
		{
			Name: "a long number in the deprecated attribute",
			Args: map[string]string{
				"rpc.grpc.status_code": "99999",
			},
		},
		{
			Name: "a negative number in the current attribute",
			Args: map[string]string{
				"rpc.response.status_code": "-32602",
			},
		},
		{
			Name: "a negative number in the deprecated attribute",
			Args: map[string]string{
				"rpc.grpc.status_code": "-32602",
			},
		},
		{
			Name: "a number with a sign in the current attribute",
			Args: map[string]string{
				"rpc.response.status_code": "+5",
			},
		},
		{
			Name: "a number with a sign in the deprecated attribute",
			Args: map[string]string{
				"rpc.grpc.status_code": "+5",
			},
		},
		{
			Name: "a number with leading zeros in the current attribute",
			Args: map[string]string{
				"rpc.response.status_code": "00014",
			},
		},
		{
			Name: "a number with leading zeros in the deprecated attribute",
			Args: map[string]string{
				"rpc.grpc.status_code": "00014",
			},
		},
		{
			Name: "gRPC code word in the current attribute",
			Args: map[string]string{
				"rpc.response.status_code": "UNAVAILABLE",
			},
		},
		{
			Name: "gRPC code word in the deprecated attribute",
			Args: map[string]string{
				"rpc.grpc.status_code": "UNAVAILABLE",
			},
		},
		{
			Name: "text that is no code in the current attribute",
			Args: map[string]string{
				"rpc.response.status_code": "BANANA",
			},
		},
		{
			Name: "a number too large for an integer in the current attribute",
			Args: map[string]string{
				"rpc.response.status_code": "99999999999999999999",
			},
		},
		{
			Name: "the longest number of an integer in the deprecated attribute",
			Args: map[string]string{
				"rpc.grpc.status_code": "-9223372036854775808",
			},
		},
		{
			Name: "numeric HTTP code",
			Args: map[string]string{
				"http.response.status_code": "503",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			attributes := telemetrytest.Attributes(tt.Args)
			for protocol := operation.ProtocolUnspecified; protocol <= operation.ProtocolRPC; protocol++ {
				allocations := testing.AllocsPerRun(runs, func() {
					attributes.Failed(protocol, false)
				})
				if allocations != 0 {
					t.Errorf("protocol %d: Failed allocates %.0f times per span, want 0 on the ingest hot path",
						protocol, allocations)
				}
			}
		})
	}
}

func TestRelevantNamesExactlyTheAttributesTheRuleReads(t *testing.T) {
	tests := []struct {
		Name string
		Args string
		Want bool
	}{
		{
			Name: "rpc response status code",
			Args: "rpc.response.status_code",
			Want: true,
		},
		{
			Name: "deprecated grpc status code",
			Args: "rpc.grpc.status_code",
			Want: true,
		},
		{
			Name: "http response status code",
			Args: "http.response.status_code",
			Want: true,
		},
		{
			Name: "deprecated http status code",
			Args: "http.status_code",
			Want: true,
		},
		{
			Name: "error type",
			Args: "error.type",
			Want: true,
		},
		{
			Name: "database system",
			Args: "db.system.name",
			Want: true,
		},
		{
			Name: "deprecated database system",
			Args: "db.system",
			Want: true,
		},
		{
			Name: "messaging system",
			Args: "messaging.system",
			Want: true,
		},
		{
			Name: "unrelated attribute",
			Args: "http.route",
		},
		{
			Name: "empty key",
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			if got := response.Relevant(tt.Args); got != tt.Want {
				t.Errorf("Relevant(%q) = %v, want %v", tt.Args, got, tt.Want)
			}
		})
	}
}

func TestEveryRelevantAttributeChangesTheDecision(t *testing.T) {
	failing := map[string]string{
		"rpc.response.status_code":  "UNAVAILABLE",
		"rpc.grpc.status_code":      "14",
		"http.response.status_code": "503",
		"http.status_code":          "503",
		"error.type":                "timeout",
	}
	for key, value := range failing {
		if !response.Relevant(key) {
			t.Errorf("%s decides Failed but Relevant(%q) is false: the adapter would drop it", key, key)
		}
		if !failed(map[string]string{key: value}, false) {
			t.Errorf("%s=%s does not mark the call failed", key, value)
		}
	}
}

func failed(values map[string]string, statusError bool) bool {
	attributes := telemetrytest.Attributes(values)
	return attributes.Failed(operation.ProtocolUnspecified, statusError)
}

func failedWith(key, code string, protocol operation.Protocol) bool {
	attributes := telemetrytest.Attributes(map[string]string{
		key: code,
	})
	return attributes.Failed(protocol, false)
}

func callsExternalSystem(values map[string]string) bool {
	attributes := telemetrytest.Attributes(values)
	return attributes.CallsExternalSystem()
}
