package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/tokenadmin"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
)

const hintTopologyDrift = "run faultline provision; immutable fields — runbook streams: changing partitions or replicas"

const (
	runbookMarker        = "runbook "
	headingMarks         = "#"
	headingDivider       = " "
	partitionPlaceholder = "<n>"
)

var partitionNumber = regexp.MustCompile(`[0-9]+$`)

func readme(t *testing.T) string {
	t.Helper()
	path := filepath.Join(otlptest.ModuleRoot(t), "deploy", "dev", "README.md")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(raw)
}

func readmeHeadings(t *testing.T) map[string]bool {
	t.Helper()
	headings := map[string]bool{}
	for line := range strings.Lines(readme(t)) {
		if title, found := headingTitle(line); found {
			headings[title] = true
		}
	}
	return headings
}

func headingTitle(line string) (string, bool) {
	marks, title, found := strings.Cut(strings.TrimSpace(line), headingDivider)
	return title, found && marks != "" && strings.Trim(marks, headingMarks) == ""
}

func printedHints() []string {
	hints := []string{
		hintTopologyDrift,
		tokens.Hint(&tokenadmin.LiveTokenError{
			ID:  "announced12",
			Err: tokenadmin.ErrLiveTokenNotShown,
		}),
	}
	refusals := []error{
		tokens.ErrBucketMissing,
		tokens.ErrNeedsRecreate,
		tokens.ErrIrreversible,
		tokens.ErrBucketDrift,
	}
	for _, err := range refusals {
		hints = append(hints, tokens.Hint(err))
	}
	return hints
}

func namedRunbooks(hints []string, headings map[string]bool) map[string]bool {
	named := map[string]bool{}
	for _, hint := range hints {
		if _, runbook, found := strings.Cut(hint, runbookMarker); found {
			named[runbook] = headings[runbook]
		}
	}
	return named
}

func TestEveryRunbookAHintNamesIsAHeadingOfTheREADME(t *testing.T) {
	got := namedRunbooks(printedHints(), readmeHeadings(t))
	if len(got) == 0 {
		t.Fatalf("no hint names a runbook: %q", printedHints())
	}
	want := map[string]bool{}
	for runbook := range got {
		want[runbook] = true
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("runbooks named by hints and found as deploy/dev/README.md headings (-want +got):\n%s", diff)
	}
}

func replicasRunbook(t *testing.T) string {
	t.Helper()
	_, section, found := strings.Cut(readme(t), "### streams: changing partitions or replicas")
	if !found {
		t.Fatal("deploy/dev/README.md has no heading streams: changing partitions or replicas")
	}
	for line := range strings.Lines(section) {
		if strings.HasPrefix(line, "- `STREAM_REPLICAS`") {
			return line
		}
	}
	t.Fatalf("the replicas runbook has no STREAM_REPLICAS step:\n%s", section)
	return ""
}

func provisionedStreams(t *testing.T) []string {
	t.Helper()
	url := startNATS(t, singleNATSNode).URLs()[0]
	provisioned(t, provisionerValues(t, url, nil))
	lister := natsjstest.JetStream(t, url).StreamNames(t.Context())
	var names []string
	for name := range lister.Name() {
		names = append(names, "`"+partitionNumber.ReplaceAllString(name, partitionPlaceholder)+"`")
	}
	if err := lister.Err(); err != nil {
		t.Fatalf("list streams: %v", err)
	}
	return lo.Uniq(names)
}

func TestTheReplicasRunbookEditsEveryProvisionedStreamUntilProvisionPasses(t *testing.T) {
	step := replicasRunbook(t)
	wanted := append(provisionedStreams(t), "edit every stream named in `diff`", "repeat until `faultline provision` exits 0")
	missing := lo.Filter(wanted, func(want string, _ int) bool {
		return !strings.Contains(step, want)
	})
	if diff := cmp.Diff([]string{}, missing); diff != "" {
		t.Errorf("the STREAM_REPLICAS step misses (-want +got):\n%s\nstep: %s", diff, step)
	}
}
