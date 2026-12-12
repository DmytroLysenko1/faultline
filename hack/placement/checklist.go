package main

import (
	"cmp"
	"context"
	"io"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/placementmap"
	"github.com/DmytroLysenko1/faultline/hack/internal/report"
)

type checklistRow string

type checklistAnswer struct {
	reviewer string
	answer   string
	pattern  string
	keys     []string
}

const (
	answerPass         = "pass"
	answerKey          = "answer"
	patternKey         = "pattern"
	sourceRow          = checklistRow("R")
	emptyAnswer        = "(empty)"
	checklistMissing   = "checklist-missing"
	checklistUnknown   = "checklist-unknown"
	checklistDuplicate = "checklist-duplicate"
	checklistReviewer  = "checklist-reviewer"
	checklistKey       = "checklist-key"
	checklistAnswerBad = "checklist-answer"
	wantWord           = "want"
	gotWord            = "got"
)

func fixedChecklist() map[checklistRow]string {
	return map[checklistRow]string{
		"I":    defaultReviewer,
		"K":    "concurrency",
		"G":    "pocock",
		"CD":   "osmani",
		"O":    "pstack",
		"P":    "concurrency",
		"stop": "concurrency",
		"R":    defaultReviewer,
	}
}

func findingAnswer() *regexp.Regexp {
	return regexp.MustCompile(`^finding:[A-Za-z0-9_./-]+\.go:[0-9]+$`)
}

func ownersAnswer() *regexp.Regexp {
	source := `[A-Za-z0-9_./-]+\.go:[0-9]+`
	more := `(` + regexp.QuoteMeta(answerSeparator) + source + `)*`
	return regexp.MustCompile(`^` + regexp.QuoteMeta(ownersPrefix) + source + more + `$`)
}

func placeholder() *regexp.Regexp {
	return regexp.MustCompile(`(?i)[<>…]|\.\.\.|todo|tbd|xxx`)
}

func answerKeys() []string {
	return []string{placementmap.ReviewerKey, answerKey, patternKey}
}

func checklistMode(ctx context.Context, parsed *options, stdout, stderr io.Writer) int {
	return report.Run(stdout, stderr, func() (report.Verdict, error) {
		mapped, err := placementmap.Read(parsed.mapPath)
		if err != nil {
			return report.Verdict{}, err
		}
		answers, err := readChecklist(parsed.checklistPath)
		if err != nil {
			return report.Verdict{}, err
		}
		return report.Verdict{
			Failing: checklistFindings(ctx, parsed.root, expectedChecklist(mapped), answers),
		}, nil
	})
}

func expectedChecklist(mapped placementmap.Map) map[checklistRow]string {
	expected := maps.Clone(fixedChecklist())
	for _, each := range mapped.Concerns {
		expected[checklistRow(pair(placementmap.ConcernKey, string(each.Concern)))] = each.Reviewer
	}
	return expected
}

func readChecklist(path string) (map[checklistRow][]checklistAnswer, error) {
	content, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, err
	}
	answers := map[checklistRow][]checklistAnswer{}
	for text := range strings.SplitSeq(string(content), "\n") {
		fields := strings.Fields(text)
		if !allowfile.Blank(fields) {
			answers[checklistRow(fields[0])] = append(answers[checklistRow(fields[0])], parseAnswer(fields[1:]))
		}
	}
	return answers, nil
}

func parseAnswer(fields []string) checklistAnswer {
	values := map[string]string{}
	keys := make([]string, 0, len(fields))
	for _, field := range fields {
		key, value, _ := strings.Cut(field, placementmap.ValueMark)
		values[key] = value
		keys = append(keys, key)
	}
	return checklistAnswer{
		reviewer: values[placementmap.ReviewerKey],
		answer:   values[answerKey],
		pattern:  values[patternKey],
		keys:     keys,
	}
}

func checklistFindings(
	ctx context.Context,
	root string,
	expected map[checklistRow]string,
	answers map[checklistRow][]checklistAnswer,
) []string {
	var lines []string
	for row, reviewer := range expected {
		lines = append(lines, rowAnswerFindings(ctx, root, row, reviewer, answers[row])...)
	}
	for row := range answers {
		if _, known := expected[row]; !known {
			lines = append(lines, checklistUnknown+kindSeparator+string(row))
		}
	}
	return lines
}

func rowAnswerFindings(ctx context.Context, root string, row checklistRow, reviewer string, given []checklistAnswer) []string {
	if len(given) == 0 {
		missing := []string{checklistMissing, string(row), pair(placementmap.ReviewerKey, reviewer)}
		return []string{strings.Join(missing, kindSeparator)}
	}
	var lines []string
	if len(given) > 1 {
		lines = append(lines, checklistDuplicate+kindSeparator+string(row))
	}
	first := given[0]
	if first.reviewer != reviewer {
		mismatch := []string{checklistReviewer, string(row), wantWord, reviewer, gotWord, first.reviewer}
		lines = append(lines, strings.Join(mismatch, kindSeparator))
	}
	lines = append(lines, keyFindings(row, first.keys)...)
	if !validAnswer(ctx, root, row, first) {
		lines = append(lines, strings.Join([]string{checklistAnswerBad, string(row), shownAnswer(first.answer)}, kindSeparator))
	}
	return lines
}

func keyFindings(row checklistRow, keys []string) []string {
	var lines []string
	for _, key := range keys {
		if !slices.Contains(answerKeys(), key) {
			lines = append(lines, strings.Join([]string{checklistKey, string(row), key}, kindSeparator))
		}
	}
	return lines
}

func validAnswer(ctx context.Context, root string, row checklistRow, given checklistAnswer) bool {
	if row != sourceRow {
		return given.answer == answerPass || resolvedFinding(root, given.answer)
	}
	return validSource(ctx, root, given)
}

func validSource(ctx context.Context, root string, given checklistAnswer) bool {
	located := ownedAnswer(given.answer) && resolved(root, given.answer)
	return located && usablePattern(given.pattern) && patternHits(ctx, root, given.pattern, answerSources(given.answer))
}

func ownedAnswer(answer string) bool {
	return ownersAnswer().MatchString(answer) || findingAnswer().MatchString(answer)
}

func usablePattern(pattern string) bool {
	return pattern != "" && !placeholder().MatchString(pattern)
}

func resolvedFinding(root, answer string) bool {
	return findingAnswer().MatchString(answer) && resolved(root, answer)
}

func resolved(root, answer string) bool {
	return !slices.ContainsFunc(answerSources(answer), func(source sourceLine) bool {
		return !source.insideFunction(root)
	})
}

func shownAnswer(answer string) string {
	return cmp.Or(answer, emptyAnswer)
}
