package main

import (
	"errors"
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
	toolsDir     = "hack/"
	toolsList    = "hack/tools.list"
	revisionPath = ":"
	rangeMark    = ".."
	shortWidth   = 7
	hashGroup    = 1
	suffixGroup  = 2
	commitPeel   = "^{commit}"
)

var errStaleAnchor = errors.New("the decisions commit is not on the base")

type pullRequest struct {
	repo sourceRepository
	base string
	head string
}

type anchorSearch struct {
	bootstrap bool
	commits   []string
	touching  []string
	findings  []string
}

type admittedBaselines struct {
	bootstrap bool
	newTools  []string
}

type fileChange struct {
	status string
	path   string
}

func (p pullRequest) check() ([]string, error) {
	search, err := p.search()
	if err != nil || len(search.findings) > 0 {
		return search.findings, err
	}
	if len(search.touching) == 0 {
		return p.withoutAnchor(search.bootstrap)
	}
	return p.fromAnchor(&search)
}

func printAnchor(stdout io.Writer, p pullRequest) ([]string, error) {
	search, err := p.search()
	if err != nil || len(search.findings) > 0 || len(search.touching) == 0 {
		return search.findings, err
	}
	_, err = fmt.Fprintln(stdout, search.touching[0])
	return nil, err
}

func (p pullRequest) search() (anchorSearch, error) {
	admitted, err := p.admittedBaselines()
	if err != nil {
		return anchorSearch{}, err
	}
	search, err := p.anchor(admitted)
	if err != nil || len(search.findings) > 0 || len(search.touching) == 0 {
		return search, err
	}
	return search, p.onBase(search.touching[0])
}

func (p pullRequest) onBase(anchor string) error {
	onBase, err := p.repo.git.isAncestor(p.base, anchor)
	if err != nil || onBase {
		return err
	}
	base := short(p.base)
	return fmt.Errorf("%w: %s does not descend from %s; rebase onto %s", errStaleAnchor, short(anchor), base, base)
}

func (p pullRequest) fromAnchor(search *anchorSearch) ([]string, error) {
	anchor := search.touching[0]
	if search.bootstrap && anchor != search.commits[0] {
		first := "bootstrap: the owner-decisions commit " + short(anchor) + " must be the first commit after " + short(p.base)
		return []string{first}, nil
	}
	return p.aroundAnchor(anchor, search.bootstrap)
}

func (p pullRequest) withoutAnchor(bootstrap bool) ([]string, error) {
	if bootstrap {
		return []string{"bootstrap: no " + judgeTool + " at " + short(p.base) + " and no decisions-only first commit"}, nil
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

func (p pullRequest) admittedBaselines() (admittedBaselines, error) {
	judged, err := p.listed("-d", p.base, judgeTool)
	if err != nil {
		return admittedBaselines{}, err
	}
	newTools, err := p.newToolBaselines()
	return admittedBaselines{
		bootstrap: !judged,
		newTools:  newTools,
	}, err
}

func (p pullRequest) newToolBaselines() ([]string, error) {
	tools, err := p.headTools()
	if err != nil {
		return nil, err
	}
	var baselines []string
	for _, tool := range tools {
		if baselines, err = p.appendNewToolBaseline(baselines, tool); err != nil {
			return nil, err
		}
	}
	return baselines, nil
}

func (p pullRequest) appendNewToolBaseline(baselines []string, tool string) ([]string, error) {
	allow := toolsDir + tool + allowSuffix
	absent, err := p.absentAtBase(toolsDir+tool, allow)
	if err != nil || !absent {
		return baselines, err
	}
	return append(baselines, allow), nil
}

func (p pullRequest) headTools() ([]string, error) {
	listed, err := p.listed(p.head, toolsList)
	if err != nil || !listed {
		return nil, err
	}
	content, err := p.repo.git.text("show", p.head+revisionPath+toolsList)
	return strings.Fields(content), err
}

func (p pullRequest) absentAtBase(tool, allow string) (bool, error) {
	atHead, err := p.listed("-d", p.head, tool)
	if err != nil || !atHead {
		return false, err
	}
	toolAtBase, err := p.listed("-d", p.base, tool)
	if err != nil || toolAtBase {
		return false, err
	}
	allowAtBase, err := p.listed(p.base, allow)
	return !allowAtBase, err
}

func (p pullRequest) listed(arguments ...string) (bool, error) {
	listing, err := p.repo.git.text(append([]string{"ls-tree"}, arguments...)...)
	return strings.TrimSpace(listing) != "", err
}

func (p pullRequest) anchor(admitted admittedBaselines) (anchorSearch, error) {
	listing, err := p.repo.git.text("rev-list", "--reverse", "--no-merges", p.base+rangeMark+p.head)
	if err != nil {
		return anchorSearch{}, err
	}
	search := anchorSearch{
		bootstrap: admitted.bootstrap,
		commits:   strings.Fields(listing),
	}
	for _, commit := range search.commits {
		if err := p.inspect(&search, commit, admitted); err != nil {
			return anchorSearch{}, err
		}
	}
	if len(search.touching) > 1 {
		search.findings = append(search.findings, fmt.Sprintf(
			"%d commits touch %s; exactly one decisions-only commit is allowed", len(search.touching), decisionsPath))
	}
	return search, nil
}

func (p pullRequest) inspect(search *anchorSearch, commit string, admitted admittedBaselines) error {
	changes, err := p.changes(commit)
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(changes, isDecisions) {
		return nil
	}
	search.touching = append(search.touching, commit)
	if foreign := foreignChanges(changes, admitted); len(foreign) > 0 {
		search.findings = append(search.findings, foreignFinding(commit, foreign))
	}
	return nil
}

func foreignChanges(changes []fileChange, admitted admittedBaselines) []fileChange {
	return slices.DeleteFunc(changes, func(change fileChange) bool {
		return isDecisions(change) || admitted.admits(change)
	})
}

func (a admittedBaselines) admits(change fileChange) bool {
	return change.newBaseline() && (a.bootstrap || slices.Contains(a.newTools, change.path))
}

func foreignFinding(commit string, foreign []fileChange) string {
	return fmt.Sprintf(
		"commit %s touches %s and %d other files (first: %s); "+
			"the decisions commit holds only decisions and the new hack/<tool>.allow baselines of tools absent at the base, "+
			"in bootstrap also any new %s baselines",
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
