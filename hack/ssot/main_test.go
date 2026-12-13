package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/tooltest"
)

const (
	corpora       = "testdata"
	globalCorpus  = "testdata/global-bad"
	helperCorpus  = "testdata/helpers-good"
	portAllowRoot = "testdata/port-allow-good"
	portAllowFile = "testdata/port-allow-good/port.allow"
	globalKey     = "global stats/stats.go uploadClassNames"
)

type args struct {
	allow     string
	arguments []string
}

type want struct {
	exit  int
	lines []string
}

type corpusTest struct {
	name string
	args args
	want want
}

func TestEveryCorpusPrintsItsFindings(t *testing.T) {
	for _, tt := range corpusTests() {
		t.Run(tt.name, func(t *testing.T) {
			checkRun(t, tt.args, tt.want)
		})
	}
}

func corpusTests() []corpusTest {
	return []corpusTest{
		{
			name: "global-bad",
			args: corpusArgs("global-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "global stats/stats.go uploadClassNames", 1),
				},
			},
		},
		{
			name: "global-errortable-bad",
			args: corpusArgs("global-errortable-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "global stats/stats.go uploadClasses", 1),
				},
			},
		},
		{
			name: "global-good",
			args: corpusArgs("global-good"),
			want: want{
				exit: 0,
			},
		},
		{
			name: "global-scalar-bad",
			args: corpusArgs("global-scalar-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "global cfg/cfg.go defaultTimeout", 1),
					allowfile.Unlisted(allowfile.SSOT, "global cfg/cfg.go hostPattern", 1),
				},
			},
		},
		{
			name: "helpers-good",
			args: corpusArgs("helpers-good"),
			want: want{
				exit: 0,
			},
		},
		{
			name: "path-bad",
			args: corpusArgs("path-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "path graph.readFile", 2),
				},
			},
		},
		{
			name: "path-good",
			args: corpusArgs("path-good"),
			want: want{
				exit: 0,
			},
		},
		{
			name: "path-joinvar-bad",
			args: corpusArgs("path-joinvar-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "path a.Read", 1),
				},
			},
		},
		{
			name: "path-reassign-bad",
			args: corpusArgs("path-reassign-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "path a.Read", 1),
				},
			},
		},
		{
			name: "port-alias-bad",
			args: corpusArgs("port-alias-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "port example.com/faultline/ingest.SpanJournal use", 1),
				},
			},
		},
		{
			name: "port-allow-good",
			args: corpusArgs("port-allow-good"),
			want: want{
				exit: 0,
			},
		},
		{
			name: "port-assert-bad",
			args: corpusArgs("port-assert-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "port example.com/faultline/ingest.SpanJournal use", 1),
				},
			},
		},
		{
			name: "port-bad",
			args: corpusArgs("port-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "port example.com/faultline/rolestack.Clock natsunit", 1),
				},
			},
		},
		{
			name: "port-borrow-control-bad",
			args: corpusArgs("port-borrow-control-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "port example.com/n/proc.Writer ck report", 2),
				},
			},
		},
		{
			name: "port-borrow-product-bad",
			args: corpusArgs("port-borrow-product-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "port example.com/n/proc.Writer report", 1),
				},
			},
		},
		{
			name: "port-composite-bad",
			args: corpusArgs("port-composite-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "port example.com/faultline/ingest.SpanJournal use", 1),
				},
			},
		},
		{
			name: "port-conversion-bad",
			args: corpusArgs("port-conversion-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "port example.com/faultline/ingest.SpanJournal use", 1),
				},
			},
		},
		{
			name: "port-defined-bad",
			args: corpusArgs("port-defined-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "port example.com/faultline/ingest.SpanJournal use", 1),
				},
			},
		},
		{
			name: "port-embed-bad",
			args: corpusArgs("port-embed-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "port example.com/faultline/ingest.SpanJournal use", 1),
				},
			},
		},
		{
			name: "port-fakeproduct-bad",
			args: corpusArgs("port-fakeproduct-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "port example.com/c/store.Writer app", 1),
				},
			},
		},
		{
			name: "port-fakeproduct-exported-bad",
			args: corpusArgs("port-fakeproduct-exported-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "port example.com/c/store.Writer app", 1),
				},
			},
		},
		{
			name: "port-fakeproduct-reached-good",
			args: corpusArgs("port-fakeproduct-reached-good"),
			want: want{
				exit: 0,
			},
		},
		{
			name: "port-fakeproduct-unusedapi-bad",
			args: corpusArgs("port-fakeproduct-unusedapi-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "port example.com/c/store.Writer app", 1),
				},
			},
		},
		{
			name: "port-gen-good",
			args: corpusArgs("port-gen-good"),
			want: want{
				exit: 0,
			},
		},
		{
			name: "port-generic-bad",
			args: corpusArgs("port-generic-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "port example.com/faultline/ingest.SpanJournal use", 1),
				},
			},
		},
		{
			name: "port-good",
			args: corpusArgs("port-good"),
			want: want{
				exit: 0,
			},
		},
		{
			name: "port-harness-good",
			args: corpusArgs("port-harness-good"),
			want: want{
				exit: 0,
			},
		},
		{
			name: "port-nested-good",
			args: corpusArgs("port-nested-good"),
			want: want{
				exit: 0,
			},
		},
		{
			name: "port-param-bad",
			args: corpusArgs("port-param-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "port example.com/faultline/ingest.SpanJournal use", 1),
				},
			},
		},
		{
			name: "port-return-bad",
			args: corpusArgs("port-return-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "port example.com/faultline/ingest.SpanJournal journal", 1),
				},
			},
		},
		{
			name: "port-thirdalias-bad",
			args: corpusArgs("port-thirdalias-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "port example.com/faultline/ingest.SpanJournal third use", 2),
				},
			},
		},
		{
			name: "port-typeswitch-bad",
			args: corpusArgs("port-typeswitch-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "port example.com/faultline/ingest.SpanJournal use", 1),
				},
			},
		},
		{
			name: "port-var-bad",
			args: corpusArgs("port-var-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "port example.com/faultline/ingest.SpanJournal use", 1),
				},
			},
		},
		{
			name: "tables-bad",
			args: corpusArgs("tables-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(
						allowfile.SSOT,
						"table example.com/faultline/natsjs.Compression natsjs.compressionNames natsjs.compressions",
						2,
					),
				},
			},
		},
		{
			name: "tables-column-bad",
			args: corpusArgs("tables-column-bad"),
			want: want{
				exit: 1,
				lines: []string{
					"table example.com/faultline/natsjs.Compression natsjs.compressionRows tokens.compressionLabels 2, no " +
						"allow line in ssot.allow",
				},
			},
		},
		{
			name: "tables-column-classification-good",
			args: corpusArgs("tables-column-classification-good"),
			want: want{
				exit: 0,
			},
		},
		{
			name: "tables-column-partial-bad",
			args: corpusArgs("tables-column-partial-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "table ex/a.Reason a.reasonRows b.retryable", 2),
				},
			},
		},
		{
			name: "tables-definition-good",
			args: corpusArgs("tables-definition-good"),
			want: want{
				exit: 0,
			},
		},
		{
			name: "tables-func-bad",
			args: corpusArgs("tables-func-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "table tablesfunc/kind.Kind kind.Names report.Titles", 2),
				},
			},
		},
		{
			name: "tables-func-classification-good",
			args: corpusArgs("tables-func-classification-good"),
			want: want{
				exit: 0,
			},
		},
		{
			name: "tables-good",
			args: corpusArgs("tables-good"),
			want: want{
				exit: 0,
			},
		},
		{
			name: "tables-index-bad",
			args: corpusArgs("tables-index-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "table example.com/i/a.Level b.Escalates b.Rank", 2),
				},
			},
		},
		{
			name: "tables-plainstring-bad",
			args: corpusArgs("tables-plainstring-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "table string b.Writes c.Writes", 2),
				},
			},
		},
		{
			name: "tables-predicate-bad",
			args: corpusArgs("tables-predicate-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(
						allowfile.SSOT,
						"table example.com/faultline/natsjs.Reason checkpoint.chunkRetryable natsjs.Reason.Retryable",
						2,
					),
				},
			},
		},
		{
			name: "tables-struct-bad",
			args: corpusArgs("tables-struct-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(
						allowfile.SSOT,
						"table example.com/faultline/natsjs.StreamOp natsjs.guards tokens.commandGuardedOps",
						2,
					),
				},
			},
		},
		{
			name: "tables-structrows-bad",
			args: corpusArgs("tables-structrows-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(
						allowfile.SSOT,
						"table example.com/faultline/admission.Reason admission.Rows otlp.Labels",
						2,
					),
				},
			},
		},
		{
			name: "tables-structset-bad",
			args: corpusArgs("tables-structset-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "global natsjs/r.go unanswered", 1),
					allowfile.Unlisted(
						allowfile.SSOT,
						"table example.com/c/natsjs.Reason checkpoint.Retry natsjs.unanswered",
						2,
					),
				},
			},
		},
		{
			name: "tables-switch-bad",
			args: corpusArgs("tables-switch-bad"),
			want: want{
				exit: 1,
				lines: []string{
					"table example.com/faultline/admission.Reason admission.Reason.String admission.reasonWeights 2, no " +
						"allow line in ssot.allow",
				},
			},
		},
		{
			name: "tables-untyped-bad",
			args: corpusArgs("tables-untyped-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "table untyped string b.Labels c.Labels", 2),
				},
			},
		},
		{
			name: "tables-untyped-classification-good",
			args: corpusArgs("tables-untyped-classification-good"),
			want: want{
				exit: 0,
			},
		},
		{
			name: "tables-var-bad",
			args: corpusArgs("tables-var-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "global a/a.go phaseNames", 1),
					allowfile.Unlisted(allowfile.SSOT, "global b/b.go labels", 1),
					allowfile.Unlisted(allowfile.SSOT, "table example.com/v/a.Phase a.phaseNames b.labels", 2),
				},
			},
		},
		{
			name: "text-bad",
			args: corpusArgs("text-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(
						allowfile.SSOT,
						"text \"span journal unavailable\" example.com/faultline/ingest example.com/faultline/otlp",
						2,
					),
				},
			},
		},
		{
			name: "text-comma-good",
			args: corpusArgs("text-comma-good"),
			want: want{
				exit: 0,
			},
		},
		{
			name: "text-dash-bad",
			args: corpusArgs("text-dash-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(
						allowfile.SSOT,
						"text \"the receive limit must be positive\" example.com/c/a example.com/c/b",
						2,
					),
				},
			},
		},
		{
			name: "text-errorf-bad",
			args: corpusArgs("text-errorf-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(
						allowfile.SSOT,
						"text \"span journal unavailable\" example.com/faultline/ingest example.com/faultline/otlp",
						2,
					),
				},
			},
		},
		{
			name: "text-errorf-good",
			args: corpusArgs("text-errorf-good"),
			want: want{
				exit: 0,
			},
		},
		{
			name: "text-good",
			args: corpusArgs("text-good"),
			want: want{
				exit: 0,
			},
		},
		{
			name: "text-mix-bad",
			args: corpusArgs("text-mix-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(
						allowfile.SSOT,
						"text \"receive limit must be positive\" example.com/faultline/feed example.com/faultline/journaltest",
						2,
					),
				},
			},
		},
		{
			name: "text-paren-bad",
			args: corpusArgs("text-paren-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(
						allowfile.SSOT,
						"text \"receive limit must be positive\" example.com/faultline/feed example.com/faultline/journaltest",
						2,
					),
				},
			},
		},
		{
			name: "text-semicolon-bad",
			args: corpusArgs("text-semicolon-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(
						allowfile.SSOT,
						"text \"the receive limit must be positive\" example.com/c/a example.com/c/b",
						2,
					),
				},
			},
		},
		{
			name: "text-verb-bad",
			args: corpusArgs("text-verb-bad"),
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(
						allowfile.SSOT,
						"text \"the receive limit must be positive\" example.com/c/a example.com/c/b",
						2,
					),
				},
			},
		},
		{
			name: "text-verb-good",
			args: corpusArgs("text-verb-good"),
			want: want{
				exit: 0,
			},
		},
	}
}

func TestEveryCorpusHasARow(t *testing.T) {
	entries, err := os.ReadDir(corpora)
	if err != nil {
		t.Fatalf("read corpora: %v", err)
	}
	var corpusNames []string
	for _, entry := range entries {
		if entry.IsDir() {
			corpusNames = append(corpusNames, entry.Name())
		}
	}
	rowNames := make([]string, 0, len(corpusNames))
	for _, row := range corpusTests() {
		rowNames = append(rowNames, row.name)
	}
	if diff := cmp.Diff(rowNames, corpusNames); diff != "" {
		t.Errorf("corpora without a row in TestEveryCorpusPrintsItsFindings (-want +got):\n%s", diff)
	}
}

func TestTheAllowFileRatchetsExactly(t *testing.T) {
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "a count equal to its line passes silently",
			args: args{
				allow:     globalKey + " 1 — reason\n",
				arguments: []string{globalCorpus},
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "a count over its line fails",
			args: args{
				allow:     globalKey + " 0 — reason\n",
				arguments: []string{globalCorpus},
			},
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Over(allowfile.SSOT, "global stats/stats.go uploadClassNames", 1, 1, 0),
				},
			},
		},
		{
			name: "a count under its line fails",
			args: args{
				allow:     globalKey + " 3 — reason\n",
				arguments: []string{globalCorpus},
			},
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Over(allowfile.SSOT, "global stats/stats.go uploadClassNames", 1, 1, 3),
				},
			},
		},
		{
			name: "a line for a finding that is gone fails as stale",
			args: args{
				allow:     globalKey + " 1 — reason\nglobal stats/stats.go gone 1 — reason\n",
				arguments: []string{globalCorpus},
			},
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Stale(allowfile.SSOT, "global stats/stats.go gone", 2),
				},
			},
		},
		{
			name: "the port corpus passes with its allow file",
			args: args{
				arguments: []string{"-allow", portAllowFile, portAllowRoot},
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "the port corpus fails without its allow file",
			args: args{
				arguments: []string{portAllowRoot},
			},
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "port example.com/faultline/rolestack.Clock natsunit", 1),
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checkRun(t, tt.args, tt.want)
		})
	}
}

func TestFlagsAndPatterns(t *testing.T) {
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "the allow file name is printed",
			args: args{
				arguments: []string{"-allow-name"},
			},
			want: want{
				exit: 0,
				lines: []string{
					"ssot.allow",
				},
			},
		},
		{
			name: "a pattern narrows the packages",
			args: args{
				arguments: []string{"testdata/tables-var-bad", "./a/..."},
			},
			want: want{
				exit: 1,
				lines: []string{
					allowfile.Unlisted(allowfile.SSOT, "global a/a.go phaseNames", 1),
				},
			},
		},
		{
			name: "-helpers prints callee twins from different packages",
			args: args{
				arguments: []string{"-helpers", helperCorpus},
			},
			want: want{
				exit: 1,
				lines: []string{
					"helper a.Normalize b.Clean",
				},
			},
		},
		{
			name: "-helpers prints nothing without twins",
			args: args{
				arguments: []string{"-helpers", globalCorpus},
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "no root is a usage error",
			args: args{
				arguments: []string{},
			},
			want: want{
				exit: 2,
			},
		},
		{
			name: "an unknown flag is a usage error",
			args: args{
				arguments: []string{"-bogus", globalCorpus},
			},
			want: want{
				exit: 2,
			},
		},
		{
			name: "a missing root is a usage error",
			args: args{
				arguments: []string{"testdata/nowhere"},
			},
			want: want{
				exit: 2,
			},
		},
		{
			name: "a missing allow file is a usage error",
			args: args{
				arguments: []string{"-allow", "testdata/nowhere.allow", globalCorpus},
			},
			want: want{
				exit: 2,
			},
		},
		{
			name: "an allow line without a reason is a usage error",
			args: args{
				allow:     globalKey + " 1\n",
				arguments: []string{globalCorpus},
			},
			want: want{
				exit: 2,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checkRun(t, tt.args, tt.want)
		})
	}
}

func checkRun(t *testing.T, given args, expected want) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	got := want{
		exit:  run(t.Context(), tooltest.WithAllow(t, allowfile.SSOT, given.allow, given.arguments), &stdout, &stderr),
		lines: tooltest.Lines(stdout.String()),
	}
	if diff := cmp.Diff(expected, got, cmp.AllowUnexported(want{})); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s\nstderr: %s", diff, stderr.String())
	}
}

func corpusArgs(name string) args {
	root := filepath.Join(corpora, name)
	if root == portAllowRoot {
		return args{
			arguments: []string{"-allow", portAllowFile, root},
		}
	}
	return args{
		arguments: []string{root},
	}
}
