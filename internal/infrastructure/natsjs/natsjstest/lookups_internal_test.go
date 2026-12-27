package natsjstest

import (
	"errors"
	"net"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

func TestAnUnresolvedNameFailsInsideTheTest(t *testing.T) {
	server := UnresolvedName()
	host, _, err := net.SplitHostPort(HostPort(t, server.URL))
	if err != nil {
		t.Fatalf("split the unresolved url: %v", err)
	}

	addresses, err := server.LookupHost(t.Context(), host)

	failure, found := errors.AsType[*net.DNSError](err)
	if !found {
		t.Fatalf("LookupHost(%s) = %v, %v; want a failed lookup", host, addresses, err)
	}
	difftest.Assert(t, "cause", errNoNameServer.Error(), failure.Err)
	if server.Asked() == 0 {
		t.Error("the lookup did not ask the name server of the test")
	}
}
