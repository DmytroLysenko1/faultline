package main

import (
	"context"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/gitrange"
)

const (
	markdownSuffix = ".md"
	statusDeleted  = "D"
	statusRenamed  = "R"
	statusCopied   = "C"
	plainWidth     = 2
	movedWidth     = 3
	deletedNote    = "deleted"
	renamedNote    = "renamed to "
	dirGoneNote    = "directory gone"
	currentDir     = "."
	placeJoint     = ":"
)

type tree struct {
	files map[string]bool
	dirs  map[string]bool
}

type driftRange struct {
	span    gitrange.Range
	after   tree
	touched []string
	gone    map[string]string
}

func drift(ctx context.Context, span gitrange.Range) ([]string, error) {
	compared, err := rangeOf(ctx, span)
	if err != nil {
		return nil, err
	}
	scanner := newMatchers()
	var lines []string
	for _, name := range slices.Sorted(maps.Keys(compared.after.files)) {
		found, err := compared.docLines(ctx, scanner, name)
		if err != nil {
			return nil, err
		}
		lines = append(lines, found...)
	}
	return lines, nil
}

func rangeOf(ctx context.Context, span gitrange.Range) (driftRange, error) {
	before, err := treeAt(ctx, span.Repo, span.Base)
	if err != nil {
		return driftRange{}, err
	}
	after, err := treeAt(ctx, span.Repo, span.Head)
	if err != nil {
		return driftRange{}, err
	}
	touched, err := gitFields(ctx, span.Repo, "diff", "--name-only", "--diff-filter=AMR", span.Base, span.Head)
	if err != nil {
		return driftRange{}, err
	}
	gone, err := gonePaths(ctx, span, before, after)
	return driftRange{
		span:    span,
		after:   after,
		touched: touched,
		gone:    gone,
	}, err
}

func (d *driftRange) docLines(ctx context.Context, scanner matchers, name string) ([]string, error) {
	if !strings.HasSuffix(name, markdownSuffix) {
		return nil, nil
	}
	references, err := referencesIn(ctx, scanner, d.span.Repo, d.span.Head, name)
	if err != nil {
		return nil, err
	}
	return d.check(references, slices.Contains(d.touched, name)), nil
}

func (d *driftRange) check(references []reference, touched bool) []string {
	var lines []string
	for _, each := range references {
		line, drifted := d.drifted(each, touched)
		if drifted {
			lines = append(lines, line)
		}
	}
	return lines
}

func (d *driftRange) drifted(each reference, touched bool) (string, bool) {
	place := each.doc + placeJoint + strconv.Itoa(each.line)
	if moved, isGone := d.gone[each.path]; isGone {
		return place + " names " + each.path + ", " + moved, true
	}
	missing := touched && !d.after.files[each.path] && !d.after.dirs[each.path]
	return place + " names missing " + each.path, missing
}

func gonePaths(ctx context.Context, span gitrange.Range, before, after tree) (map[string]string, error) {
	status, err := gitFields(ctx, span.Repo, "diff", "--name-status", "-M", span.Base, span.Head)
	if err != nil {
		return nil, err
	}
	gone := map[string]string{}
	for index := 0; index < len(status); {
		index += statusEntry(gone, status[index:])
	}
	for dir := range before.dirs {
		if !after.dirs[dir] {
			gone[dir] = dirGoneNote
		}
	}
	return gone, nil
}

func statusEntry(gone map[string]string, status []string) int {
	code := status[0]
	switch {
	case strings.HasPrefix(code, statusDeleted):
		gone[status[1]] = deletedNote
	case strings.HasPrefix(code, statusRenamed):
		gone[status[1]] = renamedNote + status[2]
		return movedWidth
	case strings.HasPrefix(code, statusCopied):
		return movedWidth
	}
	return plainWidth
}

func treeAt(ctx context.Context, repo, ref string) (tree, error) {
	files, err := gitFields(ctx, repo, "ls-tree", "-r", "--name-only", ref)
	if err != nil {
		return tree{}, err
	}
	current := tree{
		files: map[string]bool{},
		dirs:  map[string]bool{},
	}
	for _, name := range files {
		current.files[name] = true
		for dir := path.Dir(name); dir != currentDir; dir = path.Dir(dir) {
			current.dirs[dir] = true
		}
	}
	return current, nil
}
