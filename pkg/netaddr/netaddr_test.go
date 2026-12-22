package netaddr_test

import (
	"errors"
	"net"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
)

func TestLoopbackLiteralAcceptsOnlyLoopbackIPLiterals(t *testing.T) {
	tests := []struct {
		name    string
		address string
		want    bool
	}{
		{
			name:    "ipv4 loopback",
			address: "127.0.0.1:4317",
			want:    true,
		},
		{
			name:    "ipv4 loopback range",
			address: "127.8.9.10:4317",
			want:    true,
		},
		{
			name:    "ipv6 loopback",
			address: "[::1]:4317",
			want:    true,
		},
		{
			name:    "another ipv4 loopback",
			address: "127.0.0.2:4317",
			want:    true,
		},
		{
			name:    "ipv6 loopback with a zone",
			address: "[::1%lo0]:4317",
			want:    true,
		},
		{
			name:    "ipv4 loopback mapped into ipv6",
			address: "[::ffff:127.0.0.1]:4317",
			want:    true,
		},
		{
			name:    "a short form of the loopback is no literal",
			address: "127.1:4317",
			want:    false,
		},
		{
			name:    "ipv6 wildcard",
			address: "[::]:4317",
			want:    false,
		},
		{
			name:    "an empty host",
			address: ":4317",
			want:    false,
		},
		{
			name:    "localhost is a name",
			address: "localhost:4317",
			want:    false,
		},
		{
			name:    "wildcard",
			address: "0.0.0.0:4317",
			want:    false,
		},
		{
			name:    "routable",
			address: "10.0.0.1:4317",
			want:    false,
		},
		{
			name:    "no port",
			address: "127.0.0.1",
			want:    false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, netaddr.LoopbackLiteral(tt.address)); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestValidateAcceptsOnlyAHostAndAPortInRange(t *testing.T) {
	tests := []struct {
		name    string
		address string
		wantErr error
	}{
		{
			name:    "a host with the lowest port",
			address: "collector:1",
		},
		{
			name:    "a host with the highest port",
			address: "collector:65535",
		},
		{
			name:    "whitespace inside the address",
			address: "collector :4317",
			wantErr: netaddr.ErrWhitespace,
		},
		{
			name:    "no host before the port",
			address: ":4317",
			wantErr: netaddr.ErrEmptyHost,
		},
		{
			name:    "port zero",
			address: "collector:0",
			wantErr: netaddr.ErrPort,
		},
		{
			name:    "a port past the highest",
			address: "collector:65536",
			wantErr: netaddr.ErrPort,
		},
		{
			name:    "a port that is not a number",
			address: "collector:otlp",
			wantErr: netaddr.ErrPort,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := netaddr.Validate(tt.address)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("Validate(%q) = %v, want %v", tt.address, err, tt.wantErr)
			}
		})
	}
}

func TestValidateRefusesAnAddressWithoutAPortAsAnAddressError(t *testing.T) {
	err := netaddr.Validate("collector")

	if _, ok := errors.AsType[*net.AddrError](err); !ok {
		t.Errorf("Validate(\"collector\") = %v, want a *net.AddrError", err)
	}
}

func TestValidateListenAllowsOnlyPortZeroMore(t *testing.T) {
	tests := []struct {
		name    string
		address string
		wantErr error
	}{
		{
			name:    "port zero",
			address: "127.0.0.1:0",
		},
		{
			name:    "the lowest port",
			address: "127.0.0.1:1",
		},
		{
			name:    "the highest port",
			address: "127.0.0.1:65535",
		},
		{
			name:    "a port past the highest",
			address: "127.0.0.1:65536",
			wantErr: netaddr.ErrListenPort,
		},
		{
			name:    "a negative port",
			address: "127.0.0.1:-1",
			wantErr: netaddr.ErrListenPort,
		},
		{
			name:    "an empty port",
			address: "127.0.0.1:",
			wantErr: netaddr.ErrListenPort,
		},
		{
			name:    "no host before port zero",
			address: ":0",
			wantErr: netaddr.ErrEmptyHost,
		},
		{
			name:    "whitespace before port zero",
			address: " 127.0.0.1:0",
			wantErr: netaddr.ErrWhitespace,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := netaddr.ValidateListen(tt.address)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("ValidateListen(%q) = %v, want %v", tt.address, err, tt.wantErr)
			}
		})
	}
}
