package connectapi_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"

	"github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1/faultlinev1connect"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
)

const (
	partOfTheBody     = 40_000
	windowlessStreams = 100
	largeHeaderBytes  = 4000
	changedTimeout    = 5 * time.Second
	changedSend       = 7 * time.Second
)

type readyFlag bool

func (r readyFlag) Ready() bool {
	return bool(r)
}

type serverSettings struct {
	ReadHeader      string
	Read            string
	Write           string
	Idle            string
	WriteByte       string
	HTTP1           bool
	UnencryptedHTTP bool
	TLSHTTP2        bool
}

func TestNewServerSetsDeadlinesAndProtocols(t *testing.T) {
	server := connectapi.NewServer(http.NotFoundHandler(), defaultOptions())
	got := serverSettings{
		ReadHeader:      server.ReadHeaderTimeout.String(),
		Read:            server.ReadTimeout.String(),
		Write:           server.WriteTimeout.String(),
		Idle:            server.IdleTimeout.String(),
		WriteByte:       writeByteTimeout(server).String(),
		HTTP1:           server.Protocols.HTTP1(),
		UnencryptedHTTP: server.Protocols.UnencryptedHTTP2(),
		TLSHTTP2:        server.Protocols.HTTP2(),
	}
	want := serverSettings{
		ReadHeader:      "5s",
		Read:            "30s",
		Write:           "1m0s",
		Idle:            "2m0s",
		WriteByte:       "30s",
		HTTP1:           true,
		UnencryptedHTTP: true,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("server (-want +got):\n%s", diff)
	}
}

func writeByteTimeout(server *http.Server) time.Duration {
	if server.HTTP2 == nil {
		return 0
	}
	return server.HTTP2.WriteByteTimeout
}

type haltingConn struct {
	net.Conn
	Hears   int
	Resumes <-chan struct{}
}

func (c *haltingConn) Read(p []byte) (int, error) {
	if c.Hears == 0 {
		<-c.Resumes
		return c.Conn.Read(p)
	}
	n, err := c.Conn.Read(p[:min(len(p), c.Hears)])
	c.Hears -= n
	return n, err
}

func (s pipeServer) haltingTransport(t *testing.T, hears int) *http.Transport {
	t.Helper()
	transport := s.transport(t, (*http.Protocols).SetUnencryptedHTTP2)
	transport.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		conn, err := s.Listener.Connect(ctx)
		if err != nil {
			return nil, err
		}
		return &haltingConn{
			Conn:    conn,
			Hears:   hears,
			Resumes: t.Context().Done(),
		}, nil
	}
	return transport
}

func TestAnHTTP2ClientThatStopsReadingItsConnectionReleasesTheSlots(t *testing.T) {
	type args struct {
		hears   int
		streams int
	}
	tests := []struct {
		name string
		args args
		want time.Duration
	}{
		{
			name: "before the first byte",
			args: args{
				streams: 1,
			},
			want: connectapi.SendTimeout,
		},
		{
			name: "inside a frame of the body",
			args: args{
				hears:   partOfTheBody,
				streams: 1,
			},
			want: 2 * connectapi.SendTimeout,
		},
		{
			name: "inside a frame of one of several streams",
			args: args{
				hears:   partOfTheBody,
				streams: stalledStreams,
			},
			want: 2 * connectapi.SendTimeout,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := serveLargeGraphs(t, int64(tt.args.streams))
				transport := server.haltingTransport(t, tt.args.hears)
				for range tt.args.streams {
					postInBackground(t, transport, largeGraphRequest(t))
				}
				server.checkServedAfter(t, tt.args.streams, tt.want)
				server.checkFreeSlot(t)
			})
		})
	}
}

func TestAChangedSendTimeoutMovesBothLimits(t *testing.T) {
	tests := []struct {
		name string
		args func(t *testing.T, server pipeServer) *http.Transport
		want time.Duration
	}{
		{
			name: "the connection is not read",
			args: func(t *testing.T, server pipeServer) *http.Transport {
				return server.haltingTransport(t, 0)
			},
			want: changedSend,
		},
		{
			name: "the stream is not read",
			args: func(t *testing.T, server pipeServer) *http.Transport {
				return server.transport(t, (*http.Protocols).SetUnencryptedHTTP2)
			},
			want: changedTimeout + changedSend,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				options := defaultOptions()
				options.Timeout = changedTimeout
				options.SendTimeout = changedSend
				server := servePipes(t, &staticReader{
					Snapshot: snapshotOfNodes(slowClientNodes),
				}, options)
				postInBackground(t, tt.args(t, server), largeGraphRequest(t))
				server.checkServedAfter(t, 1, tt.want)
			})
		})
	}
}

func TestStreamsWithAClosedWindowEndAtTheDeadline(t *testing.T) {
	type args struct {
		path    string
		headers []hpack.HeaderField
	}
	tests := []struct {
		name string
		args args
	}{
		{
			name: "a path nobody serves",
			args: args{
				path: "/nope",
			},
		},
		{
			name: "health",
			args: args{
				path: connectapi.HealthPath,
			},
		},
		{
			name: "readiness",
			args: args{
				path: connectapi.ReadyPath,
			},
		},
		{
			name: "a request without a slot",
			args: args{
				path: faultlinev1connect.GraphServiceGetGraphProcedure,
			},
		},
		{
			name: "a header HTTP2 forbids",
			args: args{
				path: faultlinev1connect.GraphServiceGetGraphProcedure,
				headers: []hpack.HeaderField{
					{
						Name:  "connection",
						Value: "close",
					},
				},
			},
		},
		{
			name: "headers over the size limit",
			args: args{
				path: faultlinev1connect.GraphServiceGetGraphProcedure,
				headers: slices.Repeat([]hpack.HeaderField{
					{
						Name:  "x-large",
						Value: strings.Repeat("x", largeHeaderBytes),
					},
				}, http.DefaultMaxHeaderBytes/largeHeaderBytes+1),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				options := defaultOptions()
				options.MaxConcurrent = 0
				client := servePipes(t, &staticReader{
					Snapshot: smallSnapshot(),
				}, options).windowlessClient(t)
				synctest.Wait()
				idle := runtime.NumGoroutine()
				client.open(t, windowlessStreams, tt.args.path, tt.args.headers)
				synctest.Wait()
				if diff := cmp.Diff(windowlessStreams, runtime.NumGoroutine()-idle); diff != "" {
					t.Fatalf("goroutines parked on closed windows (-want +got):\n%s", diff)
				}
				client.checkServedAfter(t, windowlessStreams, connectapi.RequestTimeout+connectapi.SendTimeout)
				synctest.Wait()
				if diff := cmp.Diff(0, runtime.NumGoroutine()-idle); diff != "" {
					t.Errorf("goroutines left after the deadline (-want +got):\n%s", diff)
				}
			})
		})
	}
}

type windowlessClient struct {
	pipeServer
	Conn   net.Conn
	Framer *http2.Framer
}

func (s pipeServer) windowlessClient(t *testing.T) *windowlessClient {
	t.Helper()
	conn, err := s.Listener.Connect(t.Context())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close the client: %v", err)
		}
	})
	framer := http2.NewFramer(conn, conn)
	resets := make(chan struct{}, windowlessStreams)
	s.Served = resets
	go signalResets(framer, resets)
	if _, err := io.WriteString(conn, http2.ClientPreface); err != nil {
		t.Fatalf("write the preface: %v", err)
	}
	closedWindow := http2.Setting{
		ID: http2.SettingInitialWindowSize,
	}
	if err := framer.WriteSettings(closedWindow); err != nil {
		t.Fatalf("write settings: %v", err)
	}
	return &windowlessClient{
		pipeServer: s,
		Conn:       conn,
		Framer:     framer,
	}
}

func signalResets(framer *http2.Framer, resets chan<- struct{}) {
	for {
		frame, err := framer.ReadFrame()
		if err != nil {
			return
		}
		if _, reset := frame.(*http2.RSTStreamFrame); reset {
			resets <- struct{}{}
		}
	}
}

func (c *windowlessClient) open(t *testing.T, streams int, path string, headers []hpack.HeaderField) {
	t.Helper()
	fields := append([]hpack.HeaderField{
		{
			Name:  ":method",
			Value: http.MethodGet,
		},
		{
			Name:  ":scheme",
			Value: "http",
		},
		{
			Name:  ":authority",
			Value: "api",
		},
		{
			Name:  ":path",
			Value: path,
		},
	}, headers...)
	var block bytes.Buffer
	encoder := hpack.NewEncoder(&block)
	for index := range streams {
		block.Reset()
		for _, field := range fields {
			if err := encoder.WriteField(field); err != nil {
				t.Fatalf("encode %s: %v", field.Name, err)
			}
		}
		if err := c.Framer.WriteHeaders(http2.HeadersFrameParam{
			StreamID:      uint32(2*index + 1),
			BlockFragment: block.Bytes(),
			EndStream:     true,
			EndHeaders:    true,
		}); err != nil {
			t.Fatalf("open stream %d: %v", index, err)
		}
	}
}

type healthReply struct {
	Status int
	Body   string
}

func TestHealthReflectsReadiness(t *testing.T) {
	tests := []struct {
		Name string
		Args readyFlag
		Want healthReply
	}{
		{
			Name: "serving answers ok",
			Args: true,
			Want: healthReply{
				Status: http.StatusOK,
				Body:   "ok\n",
			},
		},
		{
			Name: "draining or aborting answers not ready",
			Args: false,
			Want: healthReply{
				Status: http.StatusServiceUnavailable,
				Body:   "not ready\n",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, connectapi.HealthPath, http.NoBody)
			connectapi.Health(tt.Args).ServeHTTP(recorder, request)
			body, err := io.ReadAll(recorder.Result().Body)
			if err != nil {
				t.Fatalf("read body: %v", err)
			}
			got := healthReply{
				Status: recorder.Code,
				Body:   string(body),
			}
			if diff := cmp.Diff(tt.Want, got); diff != "" {
				t.Errorf("healthz (-want +got):\n%s", diff)
			}
		})
	}
}
