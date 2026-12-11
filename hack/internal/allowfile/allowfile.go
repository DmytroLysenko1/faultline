package allowfile

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/report"
)

const (
	reasonMark    = "—"
	allowFlag     = "allow"
	nameFlag      = "allow-name"
	exactFlag     = "exact"
	commentMark   = "#"
	countedFields = 2
)

var (
	ErrNoReason   = errors.New("allow line without reason")
	ErrNoCount    = errors.New("allow line without count")
	ErrDuplicate  = errors.New("duplicate allow key")
	ErrUnreadable = errors.New("read allow file")
)

type Entry struct {
	Key    string
	Count  int
	Reason string
	Line   int
}

type Entries map[string]Entry

type Flags struct {
	Path  string
	Named bool
	Exact bool
}

type Measurement struct {
	Counts  map[string]int
	Failing []string
}

type Tool struct {
	Name     string
	Flags    *Flags
	Measure  func(allowed Entries) (Measurement, error)
	Advisory func(line string) bool
}

type lineRules struct {
	counted      bool
	reasonNeeded bool
}

type policy struct {
	counted bool
	growth  bool
}

const (
	CmdBranches      = "cmd-branches.allow"
	Sleep            = "sleep.allow"
	Placement        = "placement.allow"
	RuleOwner        = "ruleowner.allow"
	Twins            = "twins.allow"
	Getters          = "getters.allow"
	LeakGuard        = "leakguard.allow"
	SSOT             = "ssot.allow"
	MutateEquivalent = "mutate-equivalent.allow"
)

func policies() map[string]policy {
	exactCounted := policy{
		counted: true,
	}
	growthCounted := policy{
		counted: true,
		growth:  true,
	}
	return map[string]policy{
		CmdBranches:      exactCounted,
		Sleep:            growthCounted,
		Placement:        growthCounted,
		RuleOwner:        exactCounted,
		Twins:            exactCounted,
		Getters:          exactCounted,
		LeakGuard:        exactCounted,
		SSOT:             exactCounted,
		MutateEquivalent: {},
	}
}

func Counted(path string) bool {
	return policies()[filepath.Base(path)].counted
}

func Register(set *flag.FlagSet, lineShape string) *Flags {
	flags := &Flags{}
	set.StringVar(&flags.Path, allowFlag, "", "allow file: "+lineShape)
	set.BoolVar(&flags.Named, nameFlag, false, "print the allow file this tool reads and exit")
	set.BoolVar(&flags.Exact, exactFlag, false, "fail on every count that differs from its allow line (baseline check)")
	return flags
}

func (t Tool) Run(stdout, stderr io.Writer) int {
	if t.Flags.Named {
		return report.Name(stdout, t.Name)
	}
	return report.Run(stdout, stderr, t.check)
}

func (t Tool) check() (report.Verdict, error) {
	allowed, err := Read(t.Name, t.Flags.Path)
	if err != nil {
		return report.Verdict{}, err
	}
	measured, err := t.Measure(allowed)
	if err != nil {
		return report.Verdict{}, err
	}
	verdict := Judge(t.Name, measured.Counts, allowed)
	if t.Flags.Exact {
		verdict = report.Verdict{
			Failing: ratchet(t.Name, measured.Counts, allowed),
		}
	}
	failing, advisory := t.split(verdict.Failing)
	return report.Verdict{
		Failing:  append(failing, measured.Failing...),
		Warnings: slices.Concat(advisory, verdict.Warnings),
	}, nil
}

func (t Tool) split(lines []string) (failing, advisory []string) {
	for _, line := range lines {
		if t.Advisory != nil && t.Advisory(line) {
			advisory = append(advisory, line)
			continue
		}
		failing = append(failing, line)
	}
	return failing, advisory
}

func Judge(name string, measured map[string]int, allowed Entries) report.Verdict {
	if policies()[name].growth {
		return growth(name, measured, allowed)
	}
	return report.Verdict{
		Failing: ratchet(name, measured, allowed),
	}
}

func Read(name, path string) (Entries, error) {
	if path == "" {
		return Entries{}, nil
	}
	content, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnreadable, err)
	}
	return Parse(name, content)
}

func Parse(name string, content []byte) (Entries, error) {
	return parse(name, content, lineRules{
		counted:      policies()[name].counted,
		reasonNeeded: true,
	})
}

func Tally(name string, content []byte) (Entries, error) {
	return parse(name, content, lineRules{
		counted:      policies()[name].counted,
		reasonNeeded: false,
	})
}

func parse(name string, content []byte, rules lineRules) (Entries, error) {
	entries := Entries{}
	for index, raw := range strings.Split(string(content), "\n") {
		if err := entries.add(name, index+1, strings.TrimSpace(raw), rules); err != nil {
			return nil, err
		}
	}
	return entries, nil
}

func (e Entries) add(name string, line int, text string, rules lineRules) error {
	if Blank(strings.Fields(text)) {
		return nil
	}
	entry, err := parseLine(text, rules)
	if err != nil {
		return fmt.Errorf("%s:%d: %w: %q", name, line, err, text)
	}
	entry.Line = line
	if _, seen := e[entry.Key]; seen {
		return fmt.Errorf("%s:%d: %w: %s", name, line, ErrDuplicate, entry.Key)
	}
	e[entry.Key] = entry
	return nil
}

func parseLine(text string, rules lineRules) (Entry, error) {
	head, reason, _ := strings.Cut(text, " "+reasonMark+" ")
	if rules.reasonNeeded && strings.TrimSpace(reason) == "" {
		return Entry{}, ErrNoReason
	}
	fields, count, err := countOf(strings.Fields(head), rules.counted)
	if err != nil {
		return Entry{}, err
	}
	return Entry{
		Key:    strings.Join(fields, " "),
		Count:  count,
		Reason: strings.TrimSpace(reason),
	}, nil
}

func countOf(fields []string, counted bool) ([]string, int, error) {
	if !counted {
		return fields, 1, nil
	}
	if len(fields) < countedFields {
		return nil, 0, ErrNoCount
	}
	count, err := strconv.Atoi(fields[len(fields)-1])
	if err != nil {
		return nil, 0, fmt.Errorf("%w: %w", ErrNoCount, err)
	}
	return fields[:len(fields)-1], count, nil
}

func ratchet(name string, measured map[string]int, allowed Entries) []string {
	lines := unlisted(name, measured, allowed)
	for _, key := range slices.Sorted(maps.Keys(measured)) {
		entry, ok := allowed[key]
		if ok && entry.Count != measured[key] {
			lines = append(lines, Over(name, key, measured[key], entry.Line, entry.Count))
		}
	}
	return append(lines, stale(name, measured, allowed)...)
}

func growth(name string, measured map[string]int, allowed Entries) report.Verdict {
	failing := unlisted(name, measured, allowed)
	for _, key := range slices.Sorted(maps.Keys(measured)) {
		entry, ok := allowed[key]
		if ok && measured[key] > entry.Count {
			failing = append(failing, Over(name, key, measured[key], entry.Line, entry.Count))
		}
	}
	return report.Verdict{
		Failing:  failing,
		Warnings: append(shrunk(name, measured, allowed), stale(name, measured, allowed)...),
	}
}

func shrunk(name string, measured map[string]int, allowed Entries) []string {
	var warnings []string
	for _, key := range slices.Sorted(maps.Keys(measured)) {
		entry, ok := allowed[key]
		if ok && measured[key] < entry.Count {
			warnings = append(warnings, Shrunk(name, key, measured[key], entry.Line))
		}
	}
	return warnings
}

func Shrunk(name, key string, count, line int) string {
	return fmt.Sprintf("shrink %s:%d to %d (%s)", name, line, count, key)
}

func Over(name, key string, count, line, allowed int) string {
	return fmt.Sprintf("%s %d, %s:%d says %d", key, count, name, line, allowed)
}

func unlisted(name string, measured map[string]int, allowed Entries) []string {
	var lines []string
	for _, key := range slices.Sorted(maps.Keys(measured)) {
		if _, ok := allowed[key]; !ok {
			lines = append(lines, Unlisted(name, key, measured[key]))
		}
	}
	return lines
}

func Unlisted(name, key string, count int) string {
	return fmt.Sprintf("%s %d, no allow line in %s", key, count, name)
}

func stale(name string, measured map[string]int, allowed Entries) []string {
	var lines []string
	for _, key := range slices.Sorted(maps.Keys(allowed)) {
		if _, ok := measured[key]; !ok {
			lines = append(lines, Stale(name, key, allowed[key].Line))
		}
	}
	return lines
}

func Stale(name, key string, line int) string {
	return fmt.Sprintf("%s stale line %s:%d", key, name, line)
}

func Blank(fields []string) bool {
	return len(fields) == 0 || strings.HasPrefix(fields[0], commentMark)
}
