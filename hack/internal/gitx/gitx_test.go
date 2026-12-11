package gitx_test

import (
	"context"
	"errors"
	"os/exec"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/gitx"
)

type args struct {
	input     string
	arguments []string
}

type want struct {
	output  string
	message string
	exit    int
}

func run(t *testing.T, given args) want {
	t.Helper()
	repo := t.TempDir()
	initialise := exec.CommandContext(t.Context(), "git", "init", "-q")
	initialise.Dir = repo
	if err := initialise.Run(); err != nil {
		t.Fatal(err)
	}
	output, err := gitx.Output(t.Context(), repo, given.input, given.arguments...)
	if err == nil {
		return want{
			output: string(output),
		}
	}
	exitError, ok := errors.AsType[*exec.ExitError](err)
	if !ok {
		t.Fatalf("err = %v, want an *exec.ExitError in the chain", err)
	}
	return want{
		message: err.Error(),
		exit:    exitError.ExitCode(),
	}
}

func TestOutputRunsGitInTheRepositoryWithTheInputOnStdin(t *testing.T) {
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "stdin reaches git and stdout comes back",
			args: args{
				input:     "faultline\n",
				arguments: []string{"hash-object", "--stdin"},
			},
			want: want{
				output: "b819bb8821e79a3da54792d7e9ac7c344c8da7ef\n",
			},
		},
		{
			name: "the command runs inside the repository",
			args: args{
				arguments: []string{"rev-parse", "--show-prefix"},
			},
			want: want{
				output: "\n",
			},
		},
		{
			name: "a failing command names its arguments, the exit and the trimmed stderr",
			args: args{
				arguments: []string{"rev-parse", "--verify", "-q", "nowhere^{commit}"},
			},
			want: want{
				message: "git rev-parse --verify -q nowhere^{commit}: exit status 1: ",
				exit:    1,
			},
		},
		{
			name: "stderr of the failure is part of the message",
			args: args{
				arguments: []string{"cat-file", "-p", "nowhere"},
			},
			want: want{
				message: "git cat-file -p nowhere: exit status 128: fatal: Not a valid object name nowhere",
				exit:    128,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, run(t, tt.args), cmp.AllowUnexported(want{})); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestACancelledContextStopsGit(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := gitx.Output(ctx, t.TempDir(), "", "version"); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled in the chain", err)
	}
}
