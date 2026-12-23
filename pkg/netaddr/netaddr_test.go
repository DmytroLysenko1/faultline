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
			name:    "a port with a sign",
			address: "127.0.0.1:+4317",
			wantErr: netaddr.ErrPort,
		},
		{
			name:    "a port with a leading zero",
			address: "127.0.0.1:04317",
		},
		{
			name:    "a host with a zone",
			address: "[::1%lo0]:4317",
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

func TestParseListenAllowsOnlyPortZeroMore(t *testing.T) {
	tests := []struct {
		name    string
		address string
		want    netaddr.ListenAddress
		wantErr error
	}{
		{
			name:    "port zero",
			address: "127.0.0.1:0",
			want: netaddr.ListenAddress{
				Host: "127.0.0.1",
				Port: "0",
			},
		},
		{
			name:    "the lowest port",
			address: "127.0.0.1:1",
			want: netaddr.ListenAddress{
				Host: "127.0.0.1",
				Port: "1",
			},
		},
		{
			name:    "the highest port",
			address: "127.0.0.1:65535",
			want: netaddr.ListenAddress{
				Host: "127.0.0.1",
				Port: "65535",
			},
		},
		{
			name:    "ipv6 with a zone",
			address: "[::1%lo0]:4317",
			want: netaddr.ListenAddress{
				Host: "::1%lo0",
				Port: "4317",
			},
		},
		{
			name:    "a host name",
			address: "localhost:4317",
			want: netaddr.ListenAddress{
				Host: "localhost",
				Port: "4317",
			},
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
			got, err := netaddr.ParseListen(tt.address)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("ParseListen(%q) = %v, want %v", tt.address, err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
			if err == nil && got.String() != tt.address {
				t.Errorf("String() = %q, want the parsed text %q", got.String(), tt.address)
			}
		})
	}
}

func TestParseOptionalListenLeavesOnlyAnEmptyAddressUnset(t *testing.T) {
	tests := []struct {
		name    string
		address string
		want    netaddr.ListenAddress
		wantErr error
	}{
		{
			name: "empty",
		},
		{
			name:    "an address",
			address: "127.0.0.1:4318",
			want: netaddr.ListenAddress{
				Host: "127.0.0.1",
				Port: "4318",
			},
		},
		{
			name:    "only whitespace",
			address: " ",
			wantErr: netaddr.ErrWhitespace,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := netaddr.ParseOptionalListen(tt.address)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("ParseOptionalListen(%q) = %v, want %v", tt.address, err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAListenAddressIsLoopbackOnlyByItsHostLiteral(t *testing.T) {
	tests := []struct {
		name string
		host string
		want bool
	}{
		{
			name: "ipv6 loopback with a zone",
			host: "::1%lo0",
			want: true,
		},
		{
			name: "localhost is a name",
			host: "localhost",
		},
		{
			name: "no host",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			address := netaddr.ListenAddress{
				Host: tt.host,
				Port: "0",
			}
			if diff := cmp.Diff(tt.want, address.Loopback()); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
