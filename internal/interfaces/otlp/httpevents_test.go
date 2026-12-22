package otlp

import (
	"net"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/peer"

	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

const (
	refusedEvent     = "otlp.http.refused"
	refusalsPerKind  = 10
	refusingTokenID  = credential.ID("token-1")
	refusingPeerPort = 40318
)

type refusalCounts struct {
	MediaType uint64
	TooLarge  uint64
}

func TestHTTPRefusalsAreCountedAndLoggedOncePerWindowPerKind(t *testing.T) {
	logs := &logtest.Buffer{}
	clock := clocktest.NewManual(time.Unix(0, 0))
	options := DefaultOptions(logtest.Logger(logs), clock)
	recorded := newHTTPEvents(newEvents(options), options)
	client := &net.TCPAddr{
		IP:   net.ParseIP(porttest.LoopbackHost),
		Port: refusingPeerPort,
	}
	ctx := peer.NewContext(t.Context(), &peer.Peer{
		Addr: client,
	})
	for range refusalsPerKind {
		refusedAs(refusedUnsupportedMediaType)(recorded, ctx, refusingTokenID, errUnsupportedMediaType)
		refusedAs(refusedBodyTooLarge)(recorded, ctx, refusingTokenID, errBodyTooLarge)
	}
	counts := refusalCounts{
		MediaType: recorded.refused[refusedUnsupportedMediaType].Load(),
		TooLarge:  recorded.refused[refusedBodyTooLarge].Load(),
	}
	want := refusalCounts{
		MediaType: refusalsPerKind,
		TooLarge:  refusalsPerKind,
	}
	if diff := cmp.Diff(want, counts); diff != "" {
		t.Errorf("refusal counts mismatch (-want +got):\n%s", diff)
	}
	clock.Advance(LogInterval)
	refusedAs(refusedBodyTooLarge)(recorded, ctx, refusingTokenID, errBodyTooLarge)
	got := logtest.Picked(logs.All(t, refusedEvent), "reason", "token_id", "peer", "suppressed_requests")
	wantLines := []map[string]any{
		{
			"reason":              "unsupported_media_type",
			"token_id":            "token-1",
			"peer":                "127.0.0.1:40318",
			"suppressed_requests": float64(0),
		},
		{
			"reason":              "body_too_large",
			"token_id":            "token-1",
			"peer":                "127.0.0.1:40318",
			"suppressed_requests": float64(0),
		},
		{
			"reason":              "body_too_large",
			"token_id":            "token-1",
			"peer":                "127.0.0.1:40318",
			"suppressed_requests": float64(refusalsPerKind - 1),
		},
	}
	if diff := cmp.Diff(wantLines, got); diff != "" {
		t.Errorf("refusal lines mismatch (-want +got):\n%s", diff)
	}
}

func TestHTTPRefusalWithoutAPeerLogsAnEmptyPeer(t *testing.T) {
	logs := &logtest.Buffer{}
	options := DefaultOptions(logtest.Logger(logs), clocktest.NewManual(time.Unix(0, 0)))
	recorded := newHTTPEvents(newEvents(options), options)
	refusedAs(refusedPathNotFound)(recorded, t.Context(), "", errPathNotFound)
	got := logtest.Picked(logs.All(t, refusedEvent), "reason", "token_id", "peer")
	want := []map[string]any{
		{
			"reason":   "path_not_found",
			"token_id": "",
			"peer":     "",
		},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("refusal lines mismatch (-want +got):\n%s", diff)
	}
}
