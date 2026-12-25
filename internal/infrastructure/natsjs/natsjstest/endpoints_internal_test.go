package natsjstest

import (
	"errors"
	"net"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

func TestAnUnresolvedURLNeverAsksTheMachinesResolver(t *testing.T) {
	machine := net.DefaultResolver
	t.Run("the lookup fails inside the test", func(t *testing.T) {
		host, _, err := net.SplitHostPort(HostPort(t, UnresolvedURL(t)))
		if err != nil {
			t.Fatalf("split the unresolved url: %v", err)
		}

		addresses, err := net.DefaultResolver.LookupHost(t.Context(), host)

		failure, found := errors.AsType[*net.DNSError](err)
		if !found {
			t.Fatalf("LookupHost(%s) = %v, %v; want a failed lookup", host, addresses, err)
		}
		difftest.Assert(t, "cause", errNoNameServer.Error(), failure.Err)
	})
	if net.DefaultResolver != machine {
		t.Error("the machine's resolver is not back after the test")
	}
}
