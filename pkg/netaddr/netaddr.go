package netaddr

import (
	"errors"
	"net"
	"net/netip"
	"strings"
	"unicode"

	"github.com/DmytroLysenko1/faultline/pkg/size"
)

const (
	minPort = 1
	maxPort = 65535
)

var (
	ErrNotLoopback = errors.New("is not a loopback IP literal and needs TLS")
	ErrWhitespace  = errors.New("contains whitespace")
	ErrEmptyHost   = errors.New("host is empty")
	ErrPort        = errors.New("port must be 1 … 65535")
)

func LoopbackLiteral(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	parsed, err := netip.ParseAddr(host)
	return err == nil && parsed.IsLoopback()
}

func Validate(address string) error {
	if strings.ContainsFunc(address, unicode.IsSpace) {
		return ErrWhitespace
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	if host == "" {
		return ErrEmptyHost
	}
	return validatePort(port)
}

func validatePort(port string) error {
	number, err := size.ParseUnsigned(port)
	if err != nil || number < minPort || number > maxPort {
		return ErrPort
	}
	return nil
}
