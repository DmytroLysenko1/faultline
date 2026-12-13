package repopath

import (
	"testing"

	"github.com/google/go-cmp/cmp"
)

type predicates struct {
	GoFile     bool
	TestFile   bool
	InTestdata bool
	Generated  bool
	Harness    bool
	InHack     bool
	InCmd      bool
	CmdRest    string
}

func evaluate(relative string) predicates {
	rest, inCmd := CutCmd(relative)
	if !inCmd {
		rest = ""
	}
	return predicates{
		GoFile:     GoFile(relative),
		TestFile:   TestFile(relative),
		InTestdata: InTestdata(relative),
		Generated:  GeneratedPath(relative),
		Harness:    Harness(relative),
		InHack:     InHack(relative),
		InCmd:      InCmd(relative),
		CmdRest:    rest,
	}
}

func TestEachPredicateDecidesItsOwnPartOfARepositoryPath(t *testing.T) {
	tests := []struct {
		name     string
		relative string
		want     predicates
	}{
		{
			name:     "a production go file",
			relative: "internal/app/app.go",
			want: predicates{
				GoFile: true,
			},
		},
		{
			name:     "a test file is a go file too",
			relative: "internal/app/app_test.go",
			want: predicates{
				GoFile:   true,
				TestFile: true,
			},
		},
		{
			name:     "a file below a testdata segment",
			relative: "hack/twins/testdata/bad/x.go",
			want: predicates{
				GoFile:     true,
				InTestdata: true,
				InHack:     true,
			},
		},
		{
			name:     "a file literally named testdata",
			relative: "hack/testdata",
			want: predicates{
				InTestdata: true,
				InHack:     true,
			},
		},
		{
			name:     "testdata only as a name prefix",
			relative: "pkg/testdatax/x.go",
			want: predicates{
				GoFile: true,
			},
		},
		{
			name:     "a gen segment",
			relative: "api/gen/v1/x.go",
			want: predicates{
				GoFile:    true,
				Generated: true,
			},
		},
		{
			name:     "a protobuf file",
			relative: "api/x.pb.go",
			want: predicates{
				GoFile:    true,
				Generated: true,
			},
		},
		{
			name:     "a binary file under cmd",
			relative: "cmd/faultline/main.go",
			want: predicates{
				GoFile:  true,
				InCmd:   true,
				CmdRest: "faultline/main.go",
			},
		},
		{
			name:     "the cmd dir itself is not below cmd",
			relative: "cmd",
		},
		{
			name:     "cmd only as a name prefix",
			relative: "cmdline/x.go",
			want: predicates{
				GoFile: true,
			},
		},
		{
			name:     "cmd deeper than the root",
			relative: "internal/cmd/x.go",
			want: predicates{
				GoFile: true,
			},
		},
		{
			name:     "the hack dir itself is not below hack",
			relative: "hack",
		},
		{
			name:     "hack only as a name prefix",
			relative: "hacks/x.sh",
		},
		{
			name:     "a hack script",
			relative: "hack/guard-merge.sh",
			want: predicates{
				InHack: true,
			},
		},
		{
			name:     "the test root",
			relative: "test",
			want: predicates{
				Harness: true,
			},
		},
		{
			name:     "below the test root",
			relative: "test/e2e/x",
			want: predicates{
				Harness: true,
			},
		},
		{
			name:     "a dir whose name ends with test",
			relative: "pkg/envtest",
			want: predicates{
				Harness: true,
			},
		},
		{
			name:     "a dir named test deeper",
			relative: "pkg/test",
			want: predicates{
				Harness: true,
			},
		},
		{
			name:     "a production dir",
			relative: "internal/app",
		},
		{
			name:     "a dir only starting with test",
			relative: "testing/app",
		},
		{
			name:     "a dir with test inside the name",
			relative: "pkg/testkit",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, evaluate(tt.relative)); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
