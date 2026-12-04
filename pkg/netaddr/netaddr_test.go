package netaddr_test

import (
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
