package netaddr

import (
	"errors"
	"net"
	"net/netip"
)

var ErrNotLoopback = errors.New("is not a loopback IP literal and needs TLS")

func LoopbackLiteral(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	parsed, err := netip.ParseAddr(host)
	return err == nil && parsed.IsLoopback()
}
