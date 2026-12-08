package natsjs

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	wallclock "github.com/DmytroLysenko1/faultline/pkg/clock"
)

const (
	firstURL       = "nats://127.0.0.1:4222"
	rewrittenURL   = "nats://127.0.0.1:4333"
	copyConnectFor = time.Second
)

func TestSettingsKeepTheURLsTheyWereBuiltWith(t *testing.T) {
	urls := []string{firstURL}
	settings, err := NewConnSettings(&ConnOptions{
		Name:           "settings-copy",
		CredsFile:      natsjstest.WriteCreds(t),
		Clock:          wallclock.System{},
		ConnectTimeout: copyConnectFor,
		URLs:           urls,
	})
	if err != nil {
		t.Fatalf("NewConnSettings: %v", err)
	}

	urls[0] = rewrittenURL

	if diff := cmp.Diff([]string{firstURL}, settings.options.URLs); diff != "" {
		t.Errorf("settled URLs (-want +got):\n%s", diff)
	}
}
