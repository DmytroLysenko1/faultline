package connectapi_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1/faultlinev1connect"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	partOfTheBody     = 40_000
	windowlessStreams = 100
	largeHeaderBytes  = 4000
	headerTableBytes  = 4096
	changedTimeout    = 5 * time.Second
	changedSend       = 7 * time.Second
	acceptFailure     = "http: Accept error: accept tcp 127.0.0.1:8080: too many open files; retrying in 5ms"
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
	changed := defaultOptions()
	changed.Timeout = changedTimeout
	changed.SendTimeout = changedSend
	tests := []struct {
		name string
		args *connectapi.Options
		want serverSettings
	}{
		{
			name: "default options",
			args: defaultOptions(),
			want: serverSettings{
				ReadHeader:      "5s",
				Read:            "30s",
				Write:           "1m0s",
				Idle:            "2m0s",
				WriteByte:       "30s",
				HTTP1:           true,
				UnencryptedHTTP: true,
			},
		},
		{
			name: "changed timeouts move the response bounds only",
			args: changed,
			want: serverSettings{
				ReadHeader:      "5s",
				Read:            "30s",
				Write:           "12s",
				Idle:            "2m0s",
				WriteByte:       "7s",
				HTTP1:           true,
				UnencryptedHTTP: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := connectapi.NewServer(http.NotFoundHandler(), tt.args)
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
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("server (-want +got):\n%s", diff)
			}
		})
	}
}

func TestALateBodyLeavesTheRequestItsTimeByDefault(t *testing.T) {
	options := defaultOptions()
	server := connectapi.NewServer(http.NotFoundHandler(), options)
	if latest := server.ReadTimeout + options.Timeout; latest > server.WriteTimeout {
		t.Errorf("a request may end after %v, its response is cut after %v", latest, server.WriteTimeout)
	}
}

func TestTheServerWarnsAboutItsOwnFailuresInTheLogOfTheProcess(t *testing.T) {
	logs := &logtest.Buffer{}
	server := connectapi.NewServer(http.NotFoundHandler(), new(connectapi.DefaultOptions(logtest.Logger(logs))))
	server.ErrorLog.Print(acceptFailure)
	want := []map[string]any{
		{
			"level": logtest.LevelWarn,
			"msg":   acceptFailure,
		},
	}
	if diff := cmp.Diff(want, logtest.Picked(logs.Records(t), "level", "msg")); diff != "" {
		t.Errorf("log of the process (-want +got):\n%s", diff)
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
	transport := s.transport(t, speakHTTP2)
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
				server.Served.checkAfter(t, tt.args.streams, tt.want)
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
				return server.transport(t, speakHTTP2)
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
					Snapshot: topologytest.WorstSnapshot(telemetrytest.WorstService, slowClientNodes, 0),
				}, options)
				postInBackground(t, tt.args(t, server), largeGraphRequest(t))
				server.Served.checkAfter(t, 1, tt.want)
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
		want int
	}{
		{
			name: "a path nobody serves",
			args: args{
				path: "/nope",
			},
			want: http.StatusNotFound,
		},
		{
			name: "health",
			args: args{
				path: connectapi.HealthPath,
			},
			want: http.StatusOK,
		},
		{
			name: "readiness",
			args: args{
				path: connectapi.ReadyPath,
			},
			want: http.StatusServiceUnavailable,
		},
		{
			name: "a request without a slot",
			args: args{
				path: faultlinev1connect.GraphServiceGetGraphProcedure,
			},
			want: http.StatusTooManyRequests,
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
			want: http.StatusBadRequest,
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
			want: http.StatusRequestHeaderFieldsTooLarge,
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
				client.open(t, windowlessStreams, tt.args.path, tt.args.headers)
				client.Resets.checkAfter(t, windowlessStreams, connectapi.RequestTimeout+connectapi.SendTimeout)
				synctest.Wait()
				got := map[string]int{}
				for range len(client.Answers) {
					got[<-client.Answers]++
				}
				want := map[string]int{
					strconv.Itoa(tt.want): windowlessStreams,
				}
				if diff := cmp.Diff(want, got); diff != "" {
					t.Errorf("answers by status (-want +got):\n%s", diff)
				}
			})
		})
	}
}

type windowlessClient struct {
	Answers <-chan string
	Resets  timedEvents
	Conn    net.Conn
	Framer  *http2.Framer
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
	framer.ReadMetaHeaders = hpack.NewDecoder(headerTableBytes, nil)
	answers := make(chan string, windowlessStreams)
	resets := make(chan time.Time, windowlessStreams)
	go readAnswers(framer, answers, resets)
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
		Answers: answers,
		Resets: timedEvents{
			Name:    "stream resets",
			Times:   resets,
			Started: s.Served.Started,
		},
		Conn:   conn,
		Framer: framer,
	}
}

func readAnswers(framer *http2.Framer, answers chan<- string, resets chan<- time.Time) {
	for {
		frame, err := framer.ReadFrame()
		if err != nil {
			return
		}
		switch frame := frame.(type) {
		case *http2.MetaHeadersFrame:
			answers <- frame.PseudoValue("status")
		case *http2.RSTStreamFrame:
			resets <- time.Now()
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
