package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

const (
	startedVariable = "FAKE_GO_STARTED"
	releaseVariable = "FAKE_GO_RELEASE"
	firstVariable   = "FAKE_GO_FIRST"
	fakeGo          = "#!/bin/sh\nif mkdir \"$" + firstVariable + "\" 2>/dev/null; then\n" +
		"echo started >\"$" + startedVariable + "\"\nfi\nread line <\"$" + releaseVariable + "\"\nexit 1\n"
	releaseLine    = "release\n"
	releasedCalls  = 16
	cancelText     = "context canceled"
	loadFailedExit = 2
)

type interrupted struct {
	exit     int
	stdout   string
	canceled bool
}

func TestACancelDuringTheTreeLoadEndsTheRunWithoutAVerdict(t *testing.T) {
	root := t.TempDir()
	filetest.WriteAt(t, filepath.Join(root, "go.mod"), []byte("module fake\n"))
	fake := filetest.Executable(t, "go", []byte(fakeGo))
	started := filetest.Fifo(t, "started")
	release := filetest.Fifo(t, "release")
	t.Setenv("PATH", filepath.Dir(fake)+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv(startedVariable, started)
	t.Setenv(releaseVariable, release)
	t.Setenv(firstVariable, filepath.Join(t.TempDir(), "first"))
	ctx, cancel := context.WithCancel(t.Context())
	var stdout, stderr bytes.Buffer
	var exit int
	var finished sync.WaitGroup
	finished.Go(func() {
		exit = run(ctx, []string{root}, &stdout, &stderr)
	})
	if _, err := os.ReadFile(started); err != nil {
		t.Fatal(err)
	}
	cancel()
	releaseFakeGo(t, release)
	finished.Wait()
	got := interrupted{
		exit:     exit,
		stdout:   stdout.String(),
		canceled: strings.Contains(stderr.String(), cancelText),
	}
	expected := interrupted{
		exit:     loadFailedExit,
		canceled: true,
	}
	if diff := cmp.Diff(expected, got, cmp.AllowUnexported(interrupted{})); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s\nstderr: %s", diff, stderr.String())
	}
}

func releaseFakeGo(t *testing.T, release string) {
	t.Helper()
	writer, err := os.OpenFile(release, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if closeErr := writer.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})
	if _, err := writer.WriteString(strings.Repeat(releaseLine, releasedCalls)); err != nil {
		t.Fatal(err)
	}
}
