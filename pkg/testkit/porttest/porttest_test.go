package porttest_test

import (
	"net"
	"net/netip"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

type handedPort struct {
	Host           string
	BelowEphemeral bool
	Listenable     bool
}

func TestAFreePortLiesBelowEveryRangeTheKernelHandsOut(t *testing.T) {
	kernelPicked := netip.MustParseAddrPort(porttest.Occupy(t)).Port()
	address := netip.MustParseAddrPort(porttest.Free(t))
	var config net.ListenConfig
	listener, err := config.Listen(t.Context(), porttest.Network, address.String())
	if err == nil {
		err = listener.Close()
	}
	got := handedPort{
		Host:           address.Addr().String(),
		BelowEphemeral: int(address.Port()) >= porttest.FirstHandedPort && address.Port() < kernelPicked,
		Listenable:     err == nil,
	}
	want := handedPort{
		Host:           porttest.LoopbackHost,
		BelowEphemeral: true,
		Listenable:     true,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("free port %s, kernel picked %d (-want +got):\n%s", address, kernelPicked, diff)
	}
}
