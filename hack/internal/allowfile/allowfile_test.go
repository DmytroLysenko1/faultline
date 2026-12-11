package allowfile

import (
	"bytes"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/report"
)

const (
	plainName   = "x.allow"
	countedName = "hack/sleep.allow"
	growthName  = Sleep
	exactName   = Twins
)

func TestParseRejectsBrokenLines(t *testing.T) {
	type args struct {
		content   string
		allowName string
	}
	tests := []struct {
		name    string
		args    args
		wantErr error
		message string
	}{
		{
			name: "a line without the dash reason",
			args: args{
				content: "a/b.go\n",
			},
			wantErr: ErrNoReason,
			message: `x.allow:1: allow line without reason: "a/b.go"`,
		},
		{
			name: "an empty reason after the dash",
			args: args{
				content: "a/b.go — \n",
			},
			wantErr: ErrNoReason,
			message: `x.allow:1: allow line without reason: "a/b.go —"`,
		},
		{
			name: "a counted line without the count",
			args: args{
				content:   "a/b.go — why\n",
				allowName: growthName,
			},
			wantErr: ErrNoCount,
			message: `sleep.allow:1: allow line without count: "a/b.go — why"`,
		},
		{
			name: "a counted line with a non-number last field",
			args: args{
				content:   "a/b.go many — why\n",
				allowName: growthName,
			},
			wantErr: ErrNoCount,
			message: `sleep.allow:1: allow line without count: ` +
				`strconv.Atoi: parsing "many": invalid syntax: "a/b.go many — why"`,
		},
		{
			name: "a line with only the reason has no separator left after trimming",
			args: args{
				content: " — why\n",
			},
			wantErr: ErrNoReason,
			message: `x.allow:1: allow line without reason: "— why"`,
		},
		{
			name: "the same key twice names the second line",
			args: args{
				content: "# head\na/b.go — one\na/b.go — two\n",
			},
			wantErr: ErrDuplicate,
			message: "x.allow:3: duplicate allow key: a/b.go",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Parse(parsedName(tt.args.allowName), []byte(tt.args.content))
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.message, err.Error()); diff != "" {
				t.Errorf("message mismatch (-want +got):\n%s", diff)
			}
			if got != nil {
				t.Errorf("entries = %v, want nil", got)
			}
		})
	}
}

func parsedName(allowName string) string {
	if allowName == "" {
		return plainName
	}
	return allowName
}

func TestParseReadsEntriesWithLines(t *testing.T) {
	type args struct {
		content   string
		allowName string
	}
	tests := []struct {
		name string
		args args
		want Entries
	}{
		{
			name: "comments and blanks are skipped and lines are numbered from one",
			args: args{
				content: "# head\n\n  \n a/b.go  —  because  \n",
			},
			want: Entries{
				"a/b.go": {
					Key:    "a/b.go",
					Count:  1,
					Reason: "because",
					Line:   4,
				},
			},
		},
		{
			name: "a counted line splits the last field off as the count",
			args: args{
				content:   "a/b.go 3 — why\nc d 0 — two words\n",
				allowName: growthName,
			},
			want: Entries{
				"a/b.go": {
					Key:    "a/b.go",
					Count:  3,
					Reason: "why",
					Line:   1,
				},
				"c d": {
					Key:    "c d",
					Count:  0,
					Reason: "two words",
					Line:   2,
				},
			},
		},
		{
			name: "a dash inside the reason stays in the reason",
			args: args{
				content: "a — one — two\n",
			},
			want: Entries{
				"a": {
					Key:    "a",
					Count:  1,
					Reason: "one — two",
					Line:   1,
				},
			},
		},
		{
			name: "empty content is an empty set",
			args: args{
				content: "",
			},
			want: Entries{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Parse(parsedName(tt.args.allowName), []byte(tt.args.content))
			if err != nil {
				t.Fatalf("err = %v", err)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTallyCountsLegacyLinesWithoutReasons(t *testing.T) {
	type args struct {
		content string
	}
	tests := []struct {
		name    string
		args    args
		want    Entries
		wantErr error
	}{
		{
			name: "a legacy counted line without a reason is counted",
			args: args{
				content: "a/a_test.go 2\n",
			},
			want: Entries{
				"a/a_test.go": {
					Key:   "a/a_test.go",
					Count: 2,
					Line:  1,
				},
			},
		},
		{
			name: "a reasoned line keeps its reason",
			args: args{
				content: "\na/a_test.go 3 — waits on a real socket\n",
			},
			want: Entries{
				"a/a_test.go": {
					Key:    "a/a_test.go",
					Count:  3,
					Line:   2,
					Reason: "waits on a real socket",
				},
			},
		},
		{
			name: "a counted line without a count still fails",
			args: args{
				content: "a/a_test.go\n",
			},
			wantErr: ErrNoCount,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Tally(growthName, []byte(tt.args.content))
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("Tally mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestReadFromDisk(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "good.allow")
	if err := os.WriteFile(good, []byte("a — why\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	bad := filepath.Join(dir, "bad.allow")
	if err := os.WriteFile(bad, []byte("a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		path    string
		want    Entries
		wantErr error
	}{
		{
			name: "an empty path means no allow file",
			path: "",
			want: Entries{},
		},
		{
			name: "a good file is parsed",
			path: good,
			want: Entries{
				"a": {
					Key:    "a",
					Count:  1,
					Reason: "why",
					Line:   1,
				},
			},
		},
		{
			name:    "a parse error is returned",
			path:    bad,
			wantErr: ErrNoReason,
		},
		{
			name:    "a missing file is an error",
			path:    filepath.Join(dir, "missing.allow"),
			wantErr: os.ErrNotExist,
		},
		{
			name:    "a missing file is unreadable",
			path:    filepath.Join(dir, "missing.allow"),
			wantErr: ErrUnreadable,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Read(plainName, tt.path)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func allowed() Entries {
	return Entries{
		"a": {
			Key:   "a",
			Count: 2,
			Line:  3,
		},
		"b": {
			Key:   "b",
			Count: 1,
			Line:  4,
		},
		"c": {
			Key:   "c",
			Count: 5,
			Line:  7,
		},
	}
}

func TestJudgeDemandsExactEqualityForAnExactFile(t *testing.T) {
	type args struct {
		measured map[string]int
	}
	tests := []struct {
		name string
		args args
		want []string
	}{
		{
			name: "equal counts are silent",
			args: args{
				measured: map[string]int{
					"a": 2,
					"b": 1,
					"c": 5,
				},
			},
			want: nil,
		},
		{
			name: "growth and shrink both fail with the allow line",
			args: args{
				measured: map[string]int{
					"a": 3,
					"b": 0,
					"c": 5,
				},
			},
			want: []string{
				"a 3, twins.allow:3 says 2",
				"b 0, twins.allow:4 says 1",
			},
		},
		{
			name: "unlisted first then stale",
			args: args{
				measured: map[string]int{
					"z": 4,
					"a": 2,
					"b": 1,
				},
			},
			want: []string{
				"z 4, no allow line in twins.allow",
				"c stale line twins.allow:7",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Judge(exactName, tt.args.measured, allowed()).Failing
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestJudgeFailsOnlyOnGrowthForAGrowthFile(t *testing.T) {
	type args struct {
		measured map[string]int
	}
	tests := []struct {
		name string
		args args
		want report.Verdict
	}{
		{
			name: "equal counts are silent",
			args: args{
				measured: map[string]int{
					"a": 2,
					"b": 1,
					"c": 5,
				},
			},
			want: report.Verdict{},
		},
		{
			name: "growth fails",
			args: args{
				measured: map[string]int{
					"a": 3,
					"b": 1,
					"c": 5,
				},
			},
			want: report.Verdict{
				Failing: []string{"a 3, sleep.allow:3 says 2"},
			},
		},
		{
			name: "shrink is a warning naming the line and the new count",
			args: args{
				measured: map[string]int{
					"a": 2,
					"b": 1,
					"c": 4,
				},
			},
			want: report.Verdict{
				Warnings: []string{"shrink sleep.allow:7 to 4 (c)"},
			},
		},
		{
			name: "stale is a warning",
			args: args{
				measured: map[string]int{
					"a": 2,
					"b": 1,
				},
			},
			want: report.Verdict{
				Warnings: []string{"c stale line sleep.allow:7"},
			},
		},
		{
			name: "unlisted fails",
			args: args{
				measured: map[string]int{
					"z": 1,
					"a": 2,
					"b": 1,
					"c": 5,
				},
			},
			want: report.Verdict{
				Failing: []string{"z 1, no allow line in sleep.allow"},
			},
		},
		{
			name: "shrinking to zero warns and shrink precedes stale",
			args: args{
				measured: map[string]int{
					"a": 0,
					"b": 1,
				},
			},
			want: report.Verdict{Warnings: []string{
				"shrink sleep.allow:3 to 0 (a)",
				"c stale line sleep.allow:7",
			}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Judge(growthName, tt.args.measured, allowed())
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestCountedKnowsTheCountedFiles(t *testing.T) {
	tests := []struct {
		name string
		args string
		want bool
	}{
		{
			name: "bare counted name",
			args: Sleep,
			want: true,
		},
		{
			name: "counted name in a directory",
			args: countedName,
			want: true,
		},
		{
			name: "cmd branches",
			args: "hack/" + CmdBranches,
			want: true,
		},
		{
			name: "placement",
			args: Placement,
			want: true,
		},
		{
			name: "ruleowner",
			args: RuleOwner,
			want: true,
		},
		{
			name: "twins",
			args: Twins,
			want: true,
		},
		{
			name: "getters",
			args: Getters,
			want: true,
		},
		{
			name: "leakguard",
			args: LeakGuard,
			want: true,
		},
		{
			name: "ssot",
			args: SSOT,
			want: true,
		},
		{
			name: "an unrelated name",
			args: "other.allow",
			want: false,
		},
		{
			name: "a name that only ends the same",
			args: "mysleep.allow",
			want: false,
		},
		{
			name: "mutate equivalents are not counted",
			args: MutateEquivalent,
			want: false,
		},
		{
			name: "empty",
			args: "",
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Counted(tt.args); got != tt.want {
				t.Errorf("Counted(%q) = %v, want %v", tt.args, got, tt.want)
			}
		})
	}
}

func TestRegisterAddsTheSharedFlags(t *testing.T) {
	tests := []struct {
		name      string
		arguments []string
		want      Flags
	}{
		{
			name:      "all off by default",
			arguments: nil,
			want:      Flags{},
		},
		{
			name:      "each flag sets its field",
			arguments: []string{"-allow", "a.allow", "-allow-name", "-exact"},
			want: Flags{
				Path:  "a.allow",
				Named: true,
				Exact: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			set := flag.NewFlagSet("tool", flag.ContinueOnError)
			got := Register(set, "<key> <count> — <reason>")
			if err := set.Parse(tt.arguments); err != nil {
				t.Fatalf("err = %v", err)
			}
			if diff := cmp.Diff(tt.want, *got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestBlank(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want bool
	}{
		{
			name: "no fields",
			args: nil,
			want: true,
		},
		{
			name: "comment",
			args: []string{"#", "x"},
			want: true,
		},
		{
			name: "glued comment",
			args: []string{"#x"},
			want: true,
		},
		{
			name: "a key",
			args: []string{"a", "#"},
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Blank(tt.args); got != tt.want {
				t.Errorf("Blank(%q) = %v, want %v", tt.args, got, tt.want)
			}
		})
	}
}

var errMeasure = errors.New("measure failed")

func writeAllow(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "tool.allow")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func measuring(counts map[string]int, err error) func(Entries) (Measurement, error) {
	return func(Entries) (Measurement, error) {
		return Measurement{
			Counts: counts,
		}, err
	}
}

func TestToolRunJudgesTheMeasureAgainstTheAllowFile(t *testing.T) {
	type args struct {
		name     string
		content  string
		flags    Flags
		measure  func(Entries) (Measurement, error)
		advisory func(string) bool
	}
	type want struct {
		code     int
		messages []string
	}
	shrunkTo := map[string]int{
		"a": 1,
	}
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "the name flag prints the allow file name",
			args: args{
				name: growthName,
				flags: Flags{
					Named: true,
				},
				measure: measuring(nil, errMeasure),
			},
			want: want{
				code:     0,
				messages: []string{growthName},
			},
		},
		{
			name: "a missing allow file is a usage error",
			args: args{
				name: exactName,
				flags: Flags{
					Path: "missing.allow",
				},
				measure: measuring(nil, nil),
			},
			want: want{
				code: 2,
			},
		},
		{
			name: "a measure error is a usage error",
			args: args{
				name:    exactName,
				measure: measuring(nil, errMeasure),
			},
			want: want{
				code: 2,
			},
		},
		{
			name: "a shrink in an exact file fails",
			args: args{
				name:    exactName,
				content: "a 2 — why\n",
				measure: measuring(shrunkTo, nil),
			},
			want: want{
				code:     1,
				messages: []string{"a 1, twins.allow:1 says 2"},
			},
		},
		{
			name: "a shrink in a growth file only warns",
			args: args{
				name:    growthName,
				content: "a 2 — why\n",
				measure: measuring(shrunkTo, nil),
			},
			want: want{
				code:     0,
				messages: []string{"shrink sleep.allow:1 to 1 (a)"},
			},
		},
		{
			name: "the exact flag fails a shrink in a growth file",
			args: args{
				name:    growthName,
				content: "a 2 — why\n",
				flags: Flags{
					Exact: true,
				},
				measure: measuring(shrunkTo, nil),
			},
			want: want{
				code:     1,
				messages: []string{"a 1, sleep.allow:1 says 2"},
			},
		},
		{
			name: "the exact flag only warns on an advisory line",
			args: args{
				name: exactName,
				flags: Flags{
					Exact: true,
				},
				measure: measuring(map[string]int{
					"soft x": 1,
				}, nil),
				advisory: func(line string) bool {
					return strings.HasPrefix(line, "soft ")
				},
			},
			want: want{
				code: 0,
				messages: []string{
					"soft x 1, no allow line in twins.allow",
				},
			},
		},
		{
			name: "a measured failing line fails beside the judged counts",
			args: args{
				name:    exactName,
				content: "a 1 — why\n",
				flags: Flags{
					Exact: true,
				},
				measure: func(Entries) (Measurement, error) {
					return Measurement{
						Counts: map[string]int{
							"a": 1,
						},
						Failing: []string{"outside y"},
					}, nil
				},
			},
			want: want{
				code:     1,
				messages: []string{"outside y"},
			},
		},
		{
			name: "an advisory failing line only warns",
			args: args{
				name: growthName,
				measure: measuring(map[string]int{
					"soft x": 1,
					"hard y": 1,
				}, nil),
				advisory: func(line string) bool {
					return strings.HasPrefix(line, "soft ")
				},
			},
			want: want{
				code: 1,
				messages: []string{
					"hard y 1, no allow line in sleep.allow",
					"soft x 1, no allow line in sleep.allow",
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			flags := tt.args.flags
			if tt.args.content != "" {
				flags.Path = writeAllow(t, tt.args.content)
			}
			var stdout, stderr bytes.Buffer
			code := Tool{
				Name:     tt.args.name,
				Flags:    &flags,
				Measure:  tt.args.measure,
				Advisory: tt.args.advisory,
			}.Run(&stdout, &stderr)
			got := want{
				code:     code,
				messages: printed(stdout.String(), tt.want.messages),
			}
			if diff := cmp.Diff(tt.want, got, cmp.AllowUnexported(want{})); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func printed(stdout string, messages []string) []string {
	var got []string
	for line := range strings.Lines(stdout) {
		got = append(got, endingOf(strings.TrimSuffix(line, "\n"), messages))
	}
	return got
}

func endingOf(line string, messages []string) string {
	index := slices.IndexFunc(messages, func(message string) bool {
		return strings.HasSuffix(line, message)
	})
	if index < 0 {
		return line
	}
	return messages[index]
}
