package netaddr

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

const leadingZero = "0"

var ErrSameAddress = errors.New("must differ from")

type Listener struct {
	Field   fielderr.Name
	Address ListenAddress
}

func Distinct(listeners ...Listener) error {
	shared := make([]error, 0, len(listeners))
	for i, listener := range listeners {
		shared = append(shared, listener.apartFrom(listeners[:i]))
	}
	return errors.Join(shared...)
}

func (l *Listener) apartFrom(earlier []Listener) error {
	var shared []error
	for _, other := range earlier {
		if l.sharesPort(&other) {
			shared = append(shared, sharedPort(&other, l))
		}
	}
	return errors.Join(shared...)
}

func (l *Listener) sharesPort(other *Listener) bool {
	return l.Address.fixedPort() != "" &&
		l.Address.fixedPort() == other.Address.fixedPort() &&
		hostsOverlap(l.Address.Host, other.Address.Host)
}

func sharedPort(first, second *Listener) error {
	return &fielderr.Error{
		Field: second.Field,
		Err:   fmt.Errorf("%q shares port %s and %w", second.Address, second.Address.fixedPort(), ErrSameAddress),
		Bound: fielderr.Bound{
			Field: first.Field,
			Value: strconv.Quote(first.Address.String()),
		},
	}
}

func Same(endpoint string, listener ListenAddress) bool {
	host, port, err := net.SplitHostPort(endpoint)
	if err != nil || canonicalPort(port) != listener.fixedPort() {
		return false
	}
	return host == listener.Host || reaches(host, listener.Host)
}

func (a ListenAddress) fixedPort() string {
	return canonicalPort(a.Port)
}

func canonicalPort(port string) string {
	return strings.TrimLeft(port, leadingZero)
}

func hostsOverlap(one, other string) bool {
	first, firstLiteral := addressOf(one)
	second, secondLiteral := addressOf(other)
	if !firstLiteral || !secondLiteral {
		return true
	}
	return first == second || first.IsUnspecified() || second.IsUnspecified()
}

func reaches(dialed, listening string) bool {
	target, targetLiteral := addressOf(dialed)
	listener, listenerLiteral := addressOf(listening)
	if !targetLiteral || !listenerLiteral {
		return false
	}
	return target == listener || target.IsLoopback() && listener.IsUnspecified()
}
