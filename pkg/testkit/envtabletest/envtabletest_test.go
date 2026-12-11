package envtabletest_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/envtabletest"
)

func TestTheRecorderSeesEveryNameTheLookupIsAskedFor(t *testing.T) {
	var recorder envtabletest.Recorder
	lookup := recorder.Wrap(envtabletest.Values(map[string]string{
		"NATS_URL": "nats://x",
	}))
	value, set := lookup("NATS_URL")
	_, unsetSeen := lookup("GOMEMLIMIT")
	got := struct {
		Value     string
		Set       bool
		UnsetSeen bool
		Seen      map[string]bool
	}{
		Value:     value,
		Set:       set,
		UnsetSeen: unsetSeen,
		Seen:      recorder.Seen,
	}
	want := got
	want.Value = "nats://x"
	want.Set = true
	want.UnsetSeen = false
	want.Seen = map[string]bool{
		"GOMEMLIMIT": true,
		"NATS_URL":   true,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
}

func TestAcceptedNamesJoinTheRowNamesSorted(t *testing.T) {
	path := filepath.Join(t.TempDir(), "env-accepted")
	if err := os.WriteFile(path, []byte("GOMEMLIMIT\nHOME\n"), 0o600); err != nil {
		t.Fatalf("write env-accepted: %v", err)
	}
	rows := []envtabletest.Row{
		{
			Name:    "NATS_URL",
			Invalid: "::",
		},
		{
			Name:    "BIND",
			Invalid: "x",
		},
	}
	got := envtabletest.Names(rows, envtabletest.Accepted(t, path))
	want := []string{"BIND", "GOMEMLIMIT", "HOME", "NATS_URL"}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
}
