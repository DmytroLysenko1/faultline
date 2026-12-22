package netaddr_test

import (
	"errors"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

const (
	fieldFirst  fielderr.Name = "first"
	fieldSecond fielderr.Name = "second"
	fieldThird  fielderr.Name = "third"

	otlpPort = "4317"
)

func at(host, port string) netaddr.ListenAddress {
	return netaddr.ListenAddress{
		Host: host,
		Port: port,
	}
}

func TestDistinctRefusesListenersSharingAPort(t *testing.T) {
	type args struct {
		first  netaddr.ListenAddress
		second netaddr.ListenAddress
	}
	tests := []struct {
		name string
		args args
		want []string
	}{
		{
			name: "equal addresses",
			args: args{
				first:  at(porttest.LoopbackHost, otlpPort),
				second: at(porttest.LoopbackHost, otlpPort),
			},
			want: []string{`second: "127.0.0.1:4317" shares port 4317 and must differ from first ("127.0.0.1:4317")`},
		},
		{
			name: "the first is the ipv4 wildcard",
			args: args{
				first:  at("0.0.0.0", otlpPort),
				second: at(porttest.LoopbackHost, otlpPort),
			},
			want: []string{`second: "127.0.0.1:4317" shares port 4317 and must differ from first ("0.0.0.0:4317")`},
		},
		{
			name: "the second is the ipv6 wildcard",
			args: args{
				first:  at(porttest.LoopbackHost, otlpPort),
				second: at("::", otlpPort),
			},
			want: []string{`second: "[::]:4317" shares port 4317 and must differ from first ("127.0.0.1:4317")`},
		},
		{
			name: "another spelling of the ipv6 wildcard",
			args: args{
				first:  at(porttest.LoopbackHost, otlpPort),
				second: at("::0", otlpPort),
			},
			want: []string{`second: "[::0]:4317" shares port 4317 and must differ from first ("127.0.0.1:4317")`},
		},
		{
			name: "the ipv4 wildcard mapped into ipv6",
			args: args{
				first:  at(porttest.LoopbackHost, otlpPort),
				second: at("::ffff:0.0.0.0", otlpPort),
			},
			want: []string{`second: "[::ffff:0.0.0.0]:4317" shares port 4317 and must differ from first ("127.0.0.1:4317")`},
		},
		{
			name: "a wildcard with a zone",
			args: args{
				first:  at(porttest.LoopbackHost, otlpPort),
				second: at("::%lo0", otlpPort),
			},
			want: []string{`second: "[::%lo0]:4317" shares port 4317 and must differ from first ("127.0.0.1:4317")`},
		},
		{
			name: "no host",
			args: args{
				first:  at(porttest.LoopbackHost, otlpPort),
				second: at("", otlpPort),
			},
			want: []string{`second: ":4317" shares port 4317 and must differ from first ("127.0.0.1:4317")`},
		},
		{
			name: "zero as a host is no literal",
			args: args{
				first:  at(porttest.LoopbackHost, otlpPort),
				second: at("0", otlpPort),
			},
			want: []string{`second: "0:4317" shares port 4317 and must differ from first ("127.0.0.1:4317")`},
		},
		{
			name: "a hexadecimal host is no literal",
			args: args{
				first:  at("0x0.0.0.0", otlpPort),
				second: at(porttest.LoopbackHost, otlpPort),
			},
			want: []string{`second: "127.0.0.1:4317" shares port 4317 and must differ from first ("0x0.0.0.0:4317")`},
		},
		{
			name: "a host name",
			args: args{
				first:  at("localhost", otlpPort),
				second: at("::1", otlpPort),
			},
			want: []string{`second: "[::1]:4317" shares port 4317 and must differ from first ("localhost:4317")`},
		},
		{
			name: "one address mapped into ipv6",
			args: args{
				first:  at("::ffff:127.0.0.1", otlpPort),
				second: at(porttest.LoopbackHost, otlpPort),
			},
			want: []string{`second: "127.0.0.1:4317" shares port 4317 and must differ from first ("[::ffff:127.0.0.1]:4317")`},
		},
		{
			name: "one address with and without a zone",
			args: args{
				first:  at("::1%lo0", otlpPort),
				second: at("::1", otlpPort),
			},
			want: []string{`second: "[::1]:4317" shares port 4317 and must differ from first ("[::1%lo0]:4317")`},
		},
		{
			name: "one port with a leading zero",
			args: args{
				first:  at(porttest.LoopbackHost, otlpPort),
				second: at(porttest.LoopbackHost, "04317"),
			},
			want: []string{`second: "127.0.0.1:04317" shares port 4317 and must differ from first ("127.0.0.1:4317")`},
		},
		{
			name: "another port",
			args: args{
				first:  at("0.0.0.0", otlpPort),
				second: at("0.0.0.0", "4318"),
			},
		},
		{
			name: "port zero is any free port",
			args: args{
				first:  at(porttest.LoopbackHost, "0"),
				second: at(porttest.LoopbackHost, "0"),
			},
		},
		{
			name: "two loopback literals",
			args: args{
				first:  at(porttest.LoopbackHost, otlpPort),
				second: at("127.0.0.2", otlpPort),
			},
		},
		{
			name: "the loopbacks of two families",
			args: args{
				first:  at(porttest.LoopbackHost, otlpPort),
				second: at("::1", otlpPort),
			},
		},
		{
			name: "a listener that is off",
			args: args{
				second: at("0.0.0.0", otlpPort),
			},
		},
		{
			name: "two listeners that are off",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := netaddr.Distinct(netaddr.Listener{
				Field:   fieldFirst,
				Address: tt.args.first,
			}, netaddr.Listener{
				Field:   fieldSecond,
				Address: tt.args.second,
			})

			if refused := errors.Is(err, netaddr.ErrSameAddress); refused != (tt.want != nil) {
				t.Errorf("Distinct = %v, want ErrSameAddress: %t", err, tt.want != nil)
			}
			difftest.Assert(t, "refusals", tt.want, fielderrtest.Render(err))
		})
	}
}

func TestDistinctReportsEveryPairOnce(t *testing.T) {
	err := netaddr.Distinct(netaddr.Listener{
		Field:   fieldFirst,
		Address: at(porttest.LoopbackHost, otlpPort),
	}, netaddr.Listener{
		Field:   fieldSecond,
		Address: at("::1", otlpPort),
	}, netaddr.Listener{
		Field:   fieldThird,
		Address: at("0.0.0.0", otlpPort),
	})

	var refusals []string
	for _, refusal := range fielderr.Leaves(err) {
		refusals = append(refusals, refusal.Error())
	}
	difftest.Assert(t, "refusals", []string{
		`third: "0.0.0.0:4317" shares port 4317 and must differ from first ("127.0.0.1:4317")`,
		`third: "0.0.0.0:4317" shares port 4317 and must differ from second ("[::1]:4317")`,
	}, refusals)
}

func TestSameComparesCanonicalLiterals(t *testing.T) {
	type args struct {
		endpoint string
		listener netaddr.ListenAddress
	}
	tests := []struct {
		name string
		args args
		want bool
	}{
		{
			name: "equal literals",
			args: args{
				endpoint: "127.0.0.1:4317",
				listener: at(porttest.LoopbackHost, otlpPort),
			},
			want: true,
		},
		{
			name: "one address mapped into ipv6",
			args: args{
				endpoint: "[::ffff:127.0.0.1]:4317",
				listener: at(porttest.LoopbackHost, otlpPort),
			},
			want: true,
		},
		{
			name: "one address with and without a zone",
			args: args{
				endpoint: "[::1%lo0]:4317",
				listener: at("::1", otlpPort),
			},
			want: true,
		},
		{
			name: "one port with a leading zero",
			args: args{
				endpoint: "127.0.0.1:04317",
				listener: at(porttest.LoopbackHost, otlpPort),
			},
			want: true,
		},
		{
			name: "a loopback endpoint reaches the ipv4 wildcard",
			args: args{
				endpoint: "127.0.0.1:4317",
				listener: at("0.0.0.0", otlpPort),
			},
			want: true,
		},
		{
			name: "a loopback endpoint reaches the ipv6 wildcard",
			args: args{
				endpoint: "[::1]:4317",
				listener: at("::", otlpPort),
			},
			want: true,
		},
		{
			name: "a routable endpoint may be another host",
			args: args{
				endpoint: "10.0.0.5:4317",
				listener: at("0.0.0.0", otlpPort),
			},
		},
		{
			name: "a wildcard endpoint is no loopback listener",
			args: args{
				endpoint: "0.0.0.0:4317",
				listener: at(porttest.LoopbackHost, otlpPort),
			},
		},
		{
			name: "one host name",
			args: args{
				endpoint: "collector:4317",
				listener: at("collector", otlpPort),
			},
			want: true,
		},
		{
			name: "a host name against a literal",
			args: args{
				endpoint: "collector:4317",
				listener: at(porttest.LoopbackHost, otlpPort),
			},
		},
		{
			name: "another port",
			args: args{
				endpoint: "127.0.0.1:4318",
				listener: at(porttest.LoopbackHost, otlpPort),
			},
		},
		{
			name: "a listener that is off",
			args: args{
				endpoint: "127.0.0.1:4317",
			},
		},
		{
			name: "no endpoint and a listener that is off",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := netaddr.Same(tt.args.endpoint, tt.args.listener); got != tt.want {
				t.Errorf("Same(%q, %q) = %t, want %t", tt.args.endpoint, tt.args.listener, got, tt.want)
			}
		})
	}
}
