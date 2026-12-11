package main

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
)

const (
	decisionsPath = "hack/owner-decisions"
	decisionWidth = 4
	absent        = "-"
	lineBreak     = "\n"
	changeVerb    = "change "
	changeArrow   = " -> "
	changeNeeds   = " needs a one-shot owner decision: append \""
	appendTarget  = "\" to " + decisionsPath + " in a commit before "
	decisionMark  = "d"
)

var errDecision = errors.New("owner decision needs <id> <ledger-key> <from> <to>")

type decision struct {
	id   string
	key  string
	from string
	to   string
	line int
}

type sides struct {
	before     *revision
	after      *revision
	baseLedger ledger
	headLedger ledger
	format     []string
}

type pending struct {
	decisions []decision
	nextID    int
}

func compare(before, after *revision) ([]string, error) {
	compared, err := ledgers(before, after)
	if err != nil {
		return nil, err
	}
	decisions, unusable, err := decisionsOf(before)
	if err != nil {
		return nil, fmt.Errorf("base: %w", err)
	}
	undecided, err := compared.undecided(pending{
		decisions: decisions,
		nextID:    nextDecisionID(decisions),
	})
	if err != nil {
		return nil, err
	}
	isolation, err := decisionsIsolated(before, after)
	if err != nil {
		return nil, err
	}
	return slices.Concat(compared.format, unusable, undecided, isolation), nil
}

func ledgers(before, after *revision) (sides, error) {
	scope, err := scopeOf(after)
	if err != nil {
		return sides{}, fmt.Errorf("head: %w", err)
	}
	renames, err := after.renames(before)
	if err != nil {
		return sides{}, err
	}
	baseLedger, _, err := ledgerOf(before, scope.before(renames))
	if err != nil {
		return sides{}, fmt.Errorf("base: %w", err)
	}
	headLedger, format, err := ledgerOf(after, scope)
	if err != nil {
		return sides{}, fmt.Errorf("head: %w", err)
	}
	return sides{
		before:     before,
		after:      after,
		baseLedger: baseLedger.renamed(renames),
		headLedger: headLedger,
		format:     format,
	}, nil
}

func (s sides) undecided(open pending) ([]string, error) {
	var lines []string
	for _, entry := range changedKeys(s.baseLedger, s.headLedger) {
		change := decision{
			id:   decisionMark + strconv.Itoa(open.nextID),
			key:  entry,
			from: s.baseLedger.value(entry),
			to:   s.headLedger.value(entry),
		}
		line, err := s.pendingLine(open.decisions, change)
		if err != nil {
			return nil, err
		}
		if line == "" {
			continue
		}
		lines = append(lines, line)
		open.nextID++
	}
	return lines, nil
}

func (s sides) pendingLine(decisions []decision, change decision) (string, error) {
	if tightening(change.key, change.from, change.to, s.baseLedger) {
		return "", nil
	}
	valid, err := approved(s.before, decisions, change)
	if err != nil || valid {
		return "", err
	}
	return s.undecidedLine(change)
}

func (s sides) undecidedLine(change decision) (string, error) {
	first, err := s.after.firstChangeSince(s.before, sourceOf(change.key))
	if err != nil {
		return "", err
	}
	stated := change.key + " " + change.from + changeArrow + change.to
	return changeVerb + stated + changeNeeds + change.text() + appendTarget + first, nil
}

func (d decision) text() string {
	return strings.Join([]string{d.id, d.key, d.from, d.to}, " ")
}

func nextDecisionID(decisions []decision) int {
	highest := 0
	for _, each := range decisions {
		number, err := strconv.Atoi(strings.TrimLeftFunc(each.id, func(character rune) bool {
			return !unicode.IsDigit(character)
		}))
		if err == nil {
			highest = max(highest, number)
		}
	}
	return highest + 1
}

func changedKeys(before, after ledger) []string {
	keys := slices.Concat(differingKeys(before, after), differingKeys(after, before))
	slices.Sort(keys)
	return slices.Compact(keys)
}

func differingKeys(reference, compared ledger) []string {
	var keys []string
	for entry := range compared {
		if reference.value(entry) != compared.value(entry) {
			keys = append(keys, entry)
		}
	}
	return keys
}

func (d decision) covers(change decision) bool {
	return d.key == change.key && d.from == change.from && d.to == change.to
}

func approved(base *revision, decisions []decision, change decision) (bool, error) {
	matching := slices.DeleteFunc(slices.Clone(decisions), func(each decision) bool {
		return !each.covers(change)
	})
	for _, each := range matching {
		fresh, err := base.decidedAfter(each.line, sourceOf(change.key))
		if err != nil || fresh {
			return fresh, err
		}
	}
	return false, nil
}

func decisionsOf(tree *revision) ([]decision, []string, error) {
	content, found, err := tree.read(decisionsPath)
	if err != nil || !found {
		return nil, nil, err
	}
	var parsed parsedDecisions
	for index, line := range strings.Split(string(content), lineBreak) {
		parsed.add(strings.Fields(line), index+1)
	}
	return parsed.decisions, parsed.unusable, nil
}

type parsedDecisions struct {
	decisions []decision
	unusable  []string
}

func (p *parsedDecisions) add(fields []string, line int) {
	switch {
	case allowfile.Blank(fields):
	case len(fields) < decisionWidth:
		p.unusable = append(p.unusable, decisionsPath+":"+strconv.Itoa(line)+": "+errDecision.Error())
	default:
		p.decisions = append(p.decisions, decisionOf(fields, line))
	}
}

func decisionOf(fields []string, line int) decision {
	last := len(fields) - 1
	return decision{
		id:   fields[0],
		key:  strings.Join(fields[1:last-1], " "),
		from: fields[last-1],
		to:   fields[last],
		line: line,
	}
}

func decisionsIsolated(before, after *revision) ([]string, error) {
	touched, err := after.touched(before)
	if err != nil {
		return nil, err
	}
	if !slices.Contains(touched, decisionsPath) || len(touched) == 1 {
		return nil, nil
	}
	others := strconv.Itoa(len(touched) - 1)
	return []string{"owner-decisions changed together with " + others + " other files; it lands in its own PR"}, nil
}
