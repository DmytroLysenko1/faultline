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

type ListenAddress struct {
	Host string
	Port string
}

func ParseListen(address string) (ListenAddress, error) {
	host, port, err := split(address, minListenPort, ErrListenPort)
	if err != nil {
		return ListenAddress{}, err
	}
	return ListenAddress{
		Host: host,
		Port: port,
	}, nil
}

func ParseOptionalListen(address string) (ListenAddress, error) {
	if address == "" {
		return ListenAddress{}, nil
	}
	return ParseListen(address)
}

func (a ListenAddress) String() string {
	return net.JoinHostPort(a.Host, a.Port)
}

func (a ListenAddress) Loopback() bool {
	return loopbackHost(a.Host)
}

func LoopbackLiteral(address string) bool {
	host, _, err := net.SplitHostPort(address)
	return err == nil && loopbackHost(host)
}

func loopbackHost(host string) bool {
	parsed, literal := addressOf(host)
	return literal && parsed.IsLoopback()
}

func addressOf(host string) (address netip.Addr, literal bool) {
	parsed, err := netip.ParseAddr(host)
	return parsed.WithZone("").Unmap(), err == nil
}

func Validate(address string) error {
	_, _, err := split(address, minPort, ErrPort)
	return err
}

func split(address string, lowest int64, refusal error) (host, port string, err error) {
	if strings.ContainsFunc(address, unicode.IsSpace) {
		return "", "", ErrWhitespace
	}
	host, port, err = net.SplitHostPort(address)
	if err != nil {
		return "", "", err
	}
	if host == "" {
		return "", "", ErrEmptyHost
	}
	if !portInRange(port, lowest) {
		return "", "", refusal
	}
	return host, port, nil
}

func portInRange(port string, lowest int64) bool {
	number, err := size.ParseUnsigned(port)
	return err == nil && lowest <= number && number <= maxPort
}
