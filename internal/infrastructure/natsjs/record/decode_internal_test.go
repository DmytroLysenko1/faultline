package record

import (
	"errors"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
)

func entry(text string) *tableString {
	return &tableString{
		text: text,
	}
}

func TestEveryNewPairOfNamespaceAndServiceIsJudgedByTheDomain(t *testing.T) {
	shop, bank := entry("shop"), entry("bank")
	cart, card := entry("cart"), entry("card")
	if err := errors.Join(checkService(shop, cart), checkService(bank, card)); err != nil {
		t.Fatalf("two valid services: %v", err)
	}
	cart.text, card.text = "", ""

	for _, known := range [][2]*tableString{{shop, cart}, {bank, card}} {
		if err := checkService(known[0], known[1]); err != nil {
			t.Errorf("a pair already accepted went to the domain again: %v", err)
		}
	}
	for _, mixed := range [][2]*tableString{{bank, cart}, {shop, card}} {
		if err := checkService(mixed[0], mixed[1]); !errors.Is(err, resource.ErrInvalid) {
			t.Errorf("a new pair of two known strings never reached the domain: err = %v, want %v", err, resource.ErrInvalid)
		}
	}
}

func TestAnOperationIsJudgedByTheDomainOncePerProtocol(t *testing.T) {
	name := entry("GET /api/cart")
	if err := checkOperation(name, operation.ProtocolHTTP); err != nil {
		t.Fatalf("a valid operation: %v", err)
	}
	name.text = ""

	if err := checkOperation(name, operation.ProtocolHTTP); err != nil {
		t.Errorf("an operation already accepted went to the domain again: %v", err)
	}
	if err := checkOperation(name, operation.ProtocolGRPC); !errors.Is(err, operation.ErrInvalidOperation) {
		t.Errorf("a name accepted for http counts for grpc: err = %v, want %v", err, operation.ErrInvalidOperation)
	}
}
