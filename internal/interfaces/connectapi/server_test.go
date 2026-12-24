package connectapi_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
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
	server := connectapi.NewServer(http.NotFoundHandler())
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
		Write:           "0s",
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

type deafConn struct {
	net.Conn
	Listens <-chan struct{}
}

func (c *deafConn) Read(p []byte) (int, error) {
	<-c.Listens
	return c.Conn.Read(p)
}

func TestAnHTTP2ClientThatReadsNothingReleasesTheSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := servePipes(t)
		transport := server.transport(t, (*http.Protocols).SetUnencryptedHTTP2)
		transport.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			conn, err := server.Listener.Connect(ctx)
			if err != nil {
				return nil, err
			}
			return &deafConn{
				Conn:    conn,
				Listens: t.Context().Done(),
			}, nil
		}
		started := time.Now()
		postInBackground(t, &http.Client{
			Transport: transport,
		}, largeGraphRequest(t))
		waitServed(t, server.Served, slowClientPatience)
		if diff := cmp.Diff(connectapi.WriteByteTimeout, time.Since(started)); diff != "" {
			t.Errorf("the deaf client held the slot (-want +got):\n%s", diff)
		}
		server.checkFreeSlot(t)
	})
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
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", http.NoBody)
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
