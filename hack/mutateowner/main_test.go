package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/tooltest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

const (
	corpusModule  = "testdata/mod"
	outsideLine   = "owner/owner.go:8 ==/!= killed only outside the owner\n"
	equivalentBig = "owner/owner.go:12 >/<= — no test asks for numbers over 100\n"
)

func survivedLine() string {
	return allowfile.Unlisted(allowfile.MutateEquivalent, "owner/owner.go:12 >/<=", 1) + "\n"
}

type args struct {
	allow     string
	arguments []string
}

type want = tooltest.Result

func TestOwnerTestsMustKillEveryMutantOfTheirPackage(t *testing.T) {
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "a mutant killed only by another package's test and an untested mutant both fail",
			args: args{
				arguments: []string{"./owner"},
			},
			want: want{
				Exit:   1,
				Stdout: survivedLine() + outsideLine,
			},
		},
		{
			name: "an equivalent mutant on its allow line passes, the outside kill still fails",
			args: args{
				allow:     equivalentBig,
				arguments: []string{"./owner"},
			},
			want: want{
				Exit:   1,
				Stdout: outsideLine,
			},
		},
		{
			name: "an allow line for a mutant that no longer survives is stale",
			args: args{
				allow:     equivalentBig + "owner/owner.go:4 >/<= — killed by now\n",
				arguments: []string{"./owner"},
			},
			want: want{
				Exit:   1,
				Stdout: allowfile.Stale(allowfile.MutateEquivalent, "owner/owner.go:4 >/<=", 2) + "\n" + outsideLine,
			},
		},
		{
			name: "a package whose own tests kill every mutant passes",
			args: args{
				arguments: []string{"./self"},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a mutant that does not build counts as killed, not as a survivor",
			args: args{
				arguments: []string{"./broken"},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a package that does not build without a mutant is a usage error, not a kill",
			args: args{
				arguments: []string{"./uncompiled"},
			},
			want: want{
				Exit:   2,
				Stderr: "tests do not build without a mutant\n",
			},
		},
		{
			name: "tests red without a mutant are a usage error, not a kill",
			args: args{
				arguments: []string{"./red"},
			},
			want: want{
				Exit:   2,
				Stderr: "tests fail without a mutant\n",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			arguments := withAllow(t, tt.args)
			t.Chdir(corpusModule)
			if diff := cmp.Diff(tt.want, runTool(t, arguments)); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestUsageErrorsExitTwoAndTheAllowNameIsPrinted(t *testing.T) {
	tests := []struct {
		name string
		args args
		want int
	}{
		{
			name: "no package",
			args: args{
				arguments: nil,
			},
			want: 2,
		},
		{
			name: "two packages",
			args: args{
				arguments: []string{"./a", "./b"},
			},
			want: 2,
		},
		{
			name: "unknown flag",
			args: args{
				arguments: []string{"-bogus", "./owner"},
			},
			want: 2,
		},
		{
			name: "allow line without a reason",
			args: args{
				allow:     "owner/owner.go:12 >/<=\n",
				arguments: []string{"./owner"},
			},
			want: 2,
		},
		{
			name: "missing package dir",
			args: args{
				arguments: []string{"./missing"},
			},
			want: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			arguments := withAllow(t, tt.args)
			t.Chdir(corpusModule)
			if got := runTool(t, arguments).Exit; got != tt.want {
				t.Errorf("exit = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestAPackageThatDoesNotParseIsAUsageError(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "bad.go"), []byte("package bad\n\nfunc Broken( {\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := runTool(t, []string{dir}).Exit; got != 2 {
		t.Errorf("exit = %d, want 2", got)
	}
}

func TestAllowNameIsTheEquivalentMutantFile(t *testing.T) {
	got := runTool(t, []string{"-allow-name"})
	want := want{
		Exit:   0,
		Stdout: "mutate-equivalent.allow\n",
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
}

func runTool(t *testing.T, arguments []string) want {
	t.Helper()
	return tooltest.Invoke(tooltest.InContext(t, run), arguments)
}

func withAllow(t *testing.T, given args) []string {
	t.Helper()
	return tooltest.WithAllow(t, allowfile.MutateEquivalent, given.allow, given.arguments)
}

func TestAMutantRunItsDeadlineEndedIsAnErrorNotAKill(t *testing.T) {
	blocked := filetest.Fifo(t, "blocked")
	t.Setenv("GOENV", blocked)
	ctx, cancel := context.WithCancelCause(t.Context())
	var output string
	var runErr error
	var finished sync.WaitGroup
	finished.Go(func() {
		output, runErr = goRun(ctx, "version")
	})
	writer, err := os.OpenFile(blocked, os.O_WRONLY, filetest.FileMode)
	if err != nil {
		t.Fatal(err)
	}
	cancel(context.DeadlineExceeded)
	finished.Wait()
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := classify(output, runErr)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded in the chain", err)
	}
	if got != passed {
		t.Errorf("outcome = %v, want the zero outcome beside the error", got)
	}
}
