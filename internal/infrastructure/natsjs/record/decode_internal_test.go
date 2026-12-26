package record

import (
	"errors"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
)

func TestAServiceIsValidatedOncePerPairOfTableStrings(t *testing.T) {
	used := spanStrings{
		namespace: new(tableString),
		service:   new(tableString),
	}
	missing := resource.ServiceRef{}
	if err := used.checkService(missing); !errors.Is(err, resource.ErrInvalid) {
		t.Fatalf("a service without a name before any valid one: err = %v, want %v", err, resource.ErrInvalid)
	}
	named := resource.ServiceRef{
		Namespace: "shop",
		Name:      "checkout",
	}
	if err := used.checkService(named); err != nil {
		t.Fatalf("a valid service: %v", err)
	}
	if err := used.checkService(missing); err != nil {
		t.Errorf("strings already valid as namespace and service were validated again: %v", err)
	}
}

func TestAnOperationIsValidatedOncePerProtocol(t *testing.T) {
	name := new(tableString)
	unnamed := operation.Operation{
		Protocol: operation.ProtocolHTTP,
	}
	if err := name.checkOperation(unnamed); !errors.Is(err, operation.ErrInvalidOperation) {
		t.Fatalf("an operation without a name before any valid one: err = %v, want %v", err, operation.ErrInvalidOperation)
	}
	named := operation.Operation{
		Protocol: operation.ProtocolHTTP,
		Name:     "GET /api/cart",
	}
	if err := name.checkOperation(named); err != nil {
		t.Fatalf("a valid operation: %v", err)
	}
	if err := name.checkOperation(unnamed); err != nil {
		t.Errorf("a string already valid as an http operation was validated again: %v", err)
	}
	unnamed.Protocol = operation.ProtocolGRPC
	if err := name.checkOperation(unnamed); !errors.Is(err, operation.ErrInvalidOperation) {
		t.Errorf("a string valid for http counts for grpc: err = %v, want %v", err, operation.ErrInvalidOperation)
	}
}
