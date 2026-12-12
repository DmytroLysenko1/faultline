package main

import (
	"fmt"
	"io"
	"path"
	"regexp"
	"slices"
	"strings"
)

const (
	judgeTool    = "hack/allowgrowth"
	parentSuffix = "^"
	addedStatus  = "A"
	allowPattern = "hack/*.allow"
	rangeMark    = ".."
	shortWidth   = 7
	hashGroup    = 1
	suffixGroup  = 2
)

type pullRequest struct {
	repo sourceRepository
	base string
	head string
}

type anchorSearch struct {
	commits  []string
	touching []string
	findings []string
}

type fileChange struct {
	status string
	path   string
}

func (p pullRequest) check() ([]string, error) {
	bootstrap, err := p.bootstrap()
	if err != nil {
		return nil, err
	}
	search, err := p.anchor(bootstrap)
	if err != nil {
		return nil, err
	}
	if len(search.findings) > 0 {
		return search.findings, nil
	}
	if len(search.touching) == 0 {
		return p.withoutAnchor(bootstrap)
	}
	return p.fromAnchor(search, bootstrap)
}

func printAnchor(stdout io.Writer, p pullRequest) ([]string, error) {
	bootstrap, err := p.bootstrap()
	if err != nil {
		return nil, err
	}
	search, err := p.anchor(bootstrap)
	if err != nil || len(search.findings) > 0 || len(search.touching) == 0 {
		return search.findings, err
	}
	_, err = fmt.Fprintln(stdout, search.touching[0])
	return nil, err
}

func (p pullRequest) fromAnchor(search anchorSearch, bootstrap bool) ([]string, error) {
	anchor := search.touching[0]
	if bootstrap && anchor != search.commits[0] {
		first := "bootstrap: the owner-decisions commit " + short(anchor) + " must be the first commit after " + p.base
		return []string{first}, nil
	}
	return p.aroundAnchor(anchor, bootstrap)
}

func (p pullRequest) withoutAnchor(bootstrap bool) ([]string, error) {
	if bootstrap {
		return []string{"bootstrap: no " + judgeTool + " at " + p.base + " and no decisions-only first commit"}, nil
	}
	return p.compare(p.base, p.head)
}

func (p pullRequest) aroundAnchor(anchor string, bootstrap bool) ([]string, error) {
	after, err := p.compare(anchor, p.head)
	if err != nil || bootstrap {
		return after, err
	}
	before, err := p.compare(p.base, anchor+parentSuffix)
	if err != nil {
		return nil, err
	}
	return append(before, after...), nil
}

func (p pullRequest) compare(base, head string) ([]string, error) {
	lines, err := compare(p.repo.at(base), p.repo.at(head))
	if err != nil {
		return nil, fmt.Errorf("%s%s%s: %w", short(base), rangeMark, short(head), err)
	}
	return prefixed(short(base)+rangeMark+short(head)+": ", lines), nil
}

func (p pullRequest) bootstrap() (bool, error) {
	listing, err := p.repo.git.text("ls-tree", "-d", p.base, judgeTool)
	if err != nil {
		return false, err
	}
	return strings.TrimSpace(listing) == "", nil
}

func (p pullRequest) anchor(bootstrap bool) (anchorSearch, error) {
	listing, err := p.repo.git.text("rev-list", "--reverse", "--no-merges", p.base+rangeMark+p.head)
	if err != nil {
		return anchorSearch{}, err
	}
	search := anchorSearch{
		commits: strings.Fields(listing),
	}
	for _, commit := range search.commits {
		if err := p.inspect(&search, commit, bootstrap); err != nil {
			return anchorSearch{}, err
		}
	}
	if len(search.touching) > 1 {
		search.findings = append(search.findings, fmt.Sprintf(
			"%d commits touch %s; exactly one decisions-only commit is allowed", len(search.touching), decisionsPath))
	}
	return search, nil
}

func (p pullRequest) inspect(search *anchorSearch, commit string, bootstrap bool) error {
	changes, err := p.changes(commit)
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(changes, isDecisions) {
		return nil
	}
	search.touching = append(search.touching, commit)
	if foreign := foreignChanges(changes, bootstrap); len(foreign) > 0 {
		search.findings = append(search.findings, foreignFinding(commit, foreign))
	}
	return nil
}

func foreignChanges(changes []fileChange, bootstrap bool) []fileChange {
	return slices.DeleteFunc(changes, func(change fileChange) bool {
		return isDecisions(change) || bootstrap && change.newBaseline()
	})
}

func foreignFinding(commit string, foreign []fileChange) string {
	return fmt.Sprintf(
		"commit %s touches %s and %d other files (first: %s); "+
			"the decisions commit holds only decisions, in bootstrap also new %s baselines",
		short(commit), decisionsPath, len(foreign), foreign[0].path, allowPattern)
}

func (c fileChange) newBaseline() bool {
	matched, err := path.Match(allowPattern, c.path)
	return err == nil && matched && c.status == addedStatus
}

func isDecisions(change fileChange) bool {
	return change.path == decisionsPath
}

func (p pullRequest) changes(commit string) ([]fileChange, error) {
	listing, err := p.repo.git.text("diff-tree", "--no-commit-id", "--name-status", "--no-renames", "-r", commit)
	if err != nil {
		return nil, err
	}
	var changes []fileChange
	for line := range strings.Lines(listing) {
		status, name, found := strings.Cut(strings.TrimSpace(line), fieldSep)
		if found {
			changes = append(changes, fileChange{
				status: status,
				path:   name,
			})
		}
	}
	return changes, nil
}

func prefixed(prefix string, lines []string) []string {
	result := make([]string, 0, len(lines))
	for _, line := range lines {
		result = append(result, prefix+line)
	}
	return result
}

func short(ref string) string {
	match := commitHash().FindStringSubmatch(ref)
	if match == nil {
		return ref
	}
	return match[hashGroup][:shortWidth] + match[suffixGroup]
}

func commitHash() *regexp.Regexp {
	return regexp.MustCompile(`^([0-9a-f]{40}(?:[0-9a-f]{24})?)([\^~][\^~0-9]*)?$`)
}
