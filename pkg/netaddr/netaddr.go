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
	minListenPort = 0
	minPort       = 1
	maxPort       = 65535
)

var (
	ErrNotLoopback = errors.New("is not a loopback IP literal and needs TLS")
	ErrWhitespace  = errors.New("contains whitespace")
	ErrEmptyHost   = errors.New("host is empty")
	ErrPort        = errors.New("port must be 1 … 65535")
	ErrListenPort  = errors.New("listen port must be 0 … 65535")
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
	return validate(address, minPort, ErrPort)
}

func ValidateListen(address string) error {
	return validate(address, minListenPort, ErrListenPort)
}

func validate(address string, lowest int64, refusal error) error {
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
	if !portInRange(port, lowest) {
		return refusal
	}
	return nil
}

func portInRange(port string, lowest int64) bool {
	number, err := size.ParseUnsigned(port)
	return err == nil && lowest <= number && number <= maxPort
}
