package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os/exec"
	"slices"
	"strconv"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/gitx"
)

const (
	renamedMark   = "R"
	blobType      = "blob"
	treeFields    = 3
	renameFields  = 3
	fieldSep      = "\t"
	lineRange     = ","
	ancestorCheck = "--is-ancestor"
)

const notAncestorExit = 1

var errBatchHeader = errors.New("git cat-file: header without size")

type gitRepository func(input string, arguments ...string) ([]byte, error)

type sourceRepository struct {
	git gitRepository
}

type revision struct {
	repo  gitRepository
	ref   string
	files map[string][]byte
}

type blobListing struct {
	names []string
	ids   []string
}

func repositoryAt(ctx context.Context, dir string) sourceRepository {
	return sourceRepository{
		git: func(input string, arguments ...string) ([]byte, error) {
			return gitx.Output(ctx, dir, input, arguments...)
		},
	}
}

func (g gitRepository) text(arguments ...string) (string, error) {
	output, err := g("", arguments...)
	return string(output), err
}

func (r sourceRepository) at(ref string) *revision {
	return &revision{
		repo: r.git,
		ref:  ref,
	}
}

func (r *revision) git(arguments ...string) (string, error) {
	return r.repo.text(arguments...)
}

func (r *revision) load() error {
	if r.files != nil {
		return nil
	}
	listing, err := r.git("ls-tree", "-r", r.ref)
	if err != nil {
		return err
	}
	blobs := blobsOf(listing)
	contents, err := r.blobs(blobs.ids)
	if err != nil {
		return err
	}
	r.files = map[string][]byte{}
	for index, name := range blobs.names {
		r.files[name] = contents[index]
	}
	return nil
}

func blobsOf(listing string) blobListing {
	var blobs blobListing
	for line := range strings.SplitSeq(strings.TrimSpace(listing), lineBreak) {
		meta, name, found := strings.Cut(line, fieldSep)
		fields := strings.Fields(meta)
		if !found || len(fields) != treeFields || fields[1] != blobType {
			continue
		}
		blobs.names = append(blobs.names, name)
		blobs.ids = append(blobs.ids, fields[2])
	}
	return blobs
}

func (r *revision) blobs(ids []string) ([][]byte, error) {
	output, err := r.repo(strings.Join(ids, lineBreak)+lineBreak, "cat-file", "--batch")
	if err != nil {
		return nil, err
	}
	reader := bufio.NewReader(bytes.NewReader(output))
	contents := make([][]byte, 0, len(ids))
	for range ids {
		content, err := nextBlob(reader)
		if err != nil {
			return nil, err
		}
		contents = append(contents, content)
	}
	return contents, nil
}

func nextBlob(reader *bufio.Reader) ([]byte, error) {
	header, err := reader.ReadString('\n')
	if err != nil {
		return nil, fmt.Errorf("git cat-file header: %w", err)
	}
	fields := strings.Fields(header)
	if len(fields) == 0 {
		return nil, errBatchHeader
	}
	size, err := strconv.Atoi(fields[len(fields)-1])
	if err != nil {
		return nil, fmt.Errorf("git cat-file size: %w", err)
	}
	content := make([]byte, size+1)
	if _, err := io.ReadFull(reader, content); err != nil {
		return nil, err
	}
	return content[:size], nil
}

func (r *revision) names() ([]string, error) {
	if err := r.load(); err != nil {
		return nil, err
	}
	return slices.Sorted(maps.Keys(r.files)), nil
}

func (r *revision) read(name string) ([]byte, bool, error) {
	if err := r.load(); err != nil {
		return nil, false, err
	}
	content, found := r.files[name]
	return content, found, nil
}

func (r *revision) touched(base *revision) ([]string, error) {
	output, err := r.git("diff", "--name-only", base.ref, r.ref)
	if err != nil {
		return nil, err
	}
	return strings.Fields(output), nil
}

func (r *revision) renames(base *revision) (map[string]string, error) {
	output, err := r.git("diff", "-M", "--name-status", base.ref, r.ref)
	if err != nil {
		return nil, err
	}
	renames := map[string]string{}
	for line := range strings.SplitSeq(output, lineBreak) {
		fields := strings.Split(line, fieldSep)
		if len(fields) == renameFields && strings.HasPrefix(fields[0], renamedMark) {
			renames[fields[1]] = fields[2]
		}
	}
	return renames, nil
}

func (r *revision) firstChangeSince(base *revision, source string) (string, error) {
	span := base.ref + rangeMark + r.ref
	touching, err := r.git("rev-list", "--reverse", span, "--", source)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(touching) == "" {
		touching, err = r.git("rev-list", "--reverse", span)
	}
	first, _, _ := strings.Cut(strings.TrimSpace(touching), lineBreak)
	return short(first), err
}

func (r *revision) decidedAfter(line int, source string) (bool, error) {
	place := strconv.Itoa(line)
	blame, err := r.git("blame", "--porcelain", "-L", place+lineRange+place, r.ref, "--", decisionsPath)
	if err != nil {
		return false, err
	}
	decided, _, _ := strings.Cut(blame, " ")
	changed, err := r.git("log", "-1", "--format=%H", r.ref, "--", source)
	if err != nil {
		return false, err
	}
	return r.changedBefore(strings.TrimSpace(changed), decided)
}

func (r *revision) changedBefore(changed, decided string) (bool, error) {
	if changed == "" {
		return true, nil
	}
	if changed == decided {
		return false, nil
	}
	return r.repo.isAncestor(changed, decided)
}

func (g gitRepository) isAncestor(older, newer string) (bool, error) {
	_, err := g("", "merge-base", ancestorCheck, older, newer)
	if err == nil {
		return true, nil
	}
	exited, ok := errors.AsType[*exec.ExitError](err)
	if ok && exited.ExitCode() == notAncestorExit {
		return false, nil
	}
	return false, err
}
