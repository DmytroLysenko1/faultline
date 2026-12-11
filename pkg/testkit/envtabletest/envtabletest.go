package envtabletest

import (
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/envaccepted"
)

type Row struct {
	Name    string
	Invalid string
}

type Recorder struct {
	Mutex sync.Mutex
	Seen  map[string]bool
}

func (r *Recorder) Wrap(lookup func(name string) (string, bool)) func(name string) (string, bool) {
	return func(name string) (string, bool) {
		r.record(name)
		return lookup(name)
	}
}

func (r *Recorder) record(name string) {
	r.Mutex.Lock()
	defer r.Mutex.Unlock()
	if r.Seen == nil {
		r.Seen = map[string]bool{}
	}
	r.Seen[name] = true
}

func Values(values map[string]string) func(name string) (string, bool) {
	return func(name string) (string, bool) {
		value, set := values[name]
		return value, set
	}
}

func Accepted(t *testing.T, path string) []string {
	t.Helper()
	content, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		t.Fatalf("read env-accepted: %v", err)
	}
	names, err := envaccepted.Parse(string(content))
	if err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	return names
}

func Names(rows []Row, accepted []string) []string {
	names := slices.Clone(accepted)
	for _, row := range rows {
		names = append(names, row.Name)
	}
	slices.Sort(names)
	return names
}
