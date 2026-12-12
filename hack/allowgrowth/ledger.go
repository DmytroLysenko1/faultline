package main

import (
	"crypto/sha256"
	"encoding/hex"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/placementmap"
)

type family string

const (
	familyAllow    family = "allow"
	familyNolint   family = "nolint"
	familyGoleak   family = "goleak"
	familyTool     family = "tool"
	familyToolTest family = "tool-test"
	familyCI       family = "ci"
	familyGolangci family = "golangci"
	familyMake     family = "make"
	familyMap      family = "map"
	familyRequired family = "required"
	familyAccepted family = "accepted"
)

const (
	golangciPath  = ".golangci.yml"
	requiredPath  = "hack/required-tests"
	durationsPath = "hack/test-durations.txt"
	goModPath     = "go.mod"
	hackPrefix    = "hack/"
	githubDir     = ".github/"
	allowSuffix   = ".allow"
	goSuffix      = ".go"
	testdataDir   = "testdata"
	testSuffix    = "_test.go"
	cmdPrefix     = "cmd/"
	hashLength    = 12
	sourceAt      = 1
	spaceEscape   = `\x20`
	keySeparator  = " "
	singleEntry   = "1"
	unreadable    = "unreadable "
)

type ledger map[string]string

type builder struct {
	tree    *revision
	entries ledger
	format  []string
	scope   depguardScope
}

type handler struct {
	matches func(name string) bool
	add     func(name string) error
}

func key(kind family, source string, rest ...string) string {
	joined := strings.Join(append([]string{string(kind), source}, rest...), keySeparator)
	return strings.Join(strings.Fields(joined), keySeparator)
}

func familyOf(entry string) family {
	kind, _, _ := strings.Cut(entry, keySeparator)
	return family(kind)
}

func sourceOf(entry string) string {
	fields := strings.Fields(entry)
	if len(fields) <= sourceAt {
		return ""
	}
	return fields[sourceAt]
}

func escape(value string) string {
	return strings.ReplaceAll(value, keySeparator, spaceEscape)
}

func digest(content []byte) string {
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])[:hashLength]
}

func (l ledger) value(entry string) string {
	if value, ok := l[entry]; ok {
		return value
	}
	return absent
}

func (l ledger) add(entry string) {
	l.addCount(entry, 1)
}

func (l ledger) renamed(renames map[string]string) ledger {
	if len(renames) == 0 {
		return l
	}
	moved := ledger{}
	for entry, value := range l {
		moved[movedKey(entry, renames)] = value
	}
	return moved
}

func movedKey(entry string, renames map[string]string) string {
	source := sourceOf(entry)
	target, ok := renames[source]
	if !ok || !followsRenames(familyOf(entry)) {
		return entry
	}
	return strings.Replace(entry, keySeparator+source, keySeparator+target, 1)
}

func followsRenames(kind family) bool {
	return !slices.Contains([]family{familyGolangci, familyMake, familyMap, familyCI, familyToolTest}, kind)
}

func scopeOf(tree *revision) (depguardScope, error) {
	files, err := tree.names()
	if err != nil {
		return depguardScope{}, err
	}
	work := &builder{
		tree: tree,
	}
	module, err := work.module()
	if err != nil {
		return depguardScope{}, err
	}
	return depguardScope{
		files: slices.DeleteFunc(files, func(name string) bool {
			return !isGoFile(name)
		}),
		module: module,
	}, nil
}

func ledgerOf(tree *revision, scope depguardScope) (ledger, []string, error) {
	files, err := tree.names()
	if err != nil {
		return nil, nil, err
	}
	work := &builder{
		tree:    tree,
		entries: ledger{},
		scope:   scope,
	}
	inputs, err := work.makeInputs(files)
	if err != nil {
		return nil, nil, err
	}
	handlers := work.handlers(inputs)
	for _, name := range files {
		if err := addFile(handlers, name); err != nil {
			return nil, nil, err
		}
	}
	return work.entries, work.format, nil
}

func addFile(handlers []handler, name string) error {
	index := slices.IndexFunc(handlers, func(each handler) bool {
		return each.matches(name)
	})
	if index < 0 {
		return nil
	}
	return handlers[index].add(name)
}

func (b *builder) handlers(inputs makeInputs) []handler {
	return []handler{
		on(isAllowFile, b.addAllow),
		on(equals(golangciPath), b.addGolangci),
		on(equals(placementmap.Path), b.addPlacement),
		on(equals(requiredPath), b.addRequired),
		on(isAcceptedFile, b.addAccepted),
		on(equals(decisionsPath), skip),
		on(equals(durationsPath), skip),
		on(isGithubFile, b.digestAs(familyCI)),
		on(inputs.covers, b.digestAs(familyMake)),
		on(isToolFile, b.digestAs(familyTool)),
		on(isToolTest, b.addToolTest),
		on(isGoFile, b.addGo),
	}
}

func skip(string) error {
	return nil
}

func on(matches func(name string) bool, add func(name string) error) handler {
	return handler{
		matches: matches,
		add:     add,
	}
}

func equals(wanted string) func(string) bool {
	return func(name string) bool {
		return name == wanted
	}
}

func isAllowFile(name string) bool {
	return strings.HasPrefix(name, hackPrefix) && strings.HasSuffix(name, allowSuffix) && !inTestdata(name)
}

func inTestdata(name string) bool {
	return slices.Contains(strings.Split(path.Dir(name), pathSeparator), testdataDir)
}

func isGithubFile(name string) bool {
	return strings.HasPrefix(name, githubDir)
}

func isToolFile(name string) bool {
	return strings.HasPrefix(name, hackPrefix) && !strings.HasSuffix(name, testSuffix) && !inTestdata(name)
}

func isToolTest(name string) bool {
	return strings.HasPrefix(name, hackPrefix) && strings.HasSuffix(name, testSuffix)
}

func isGoFile(name string) bool {
	return strings.HasSuffix(name, goSuffix) && !inTestdata(name)
}

func (b *builder) read(name string) ([]byte, error) {
	content, _, err := b.tree.read(name)
	return content, err
}

func (b *builder) allowEntries(name string) (allowfile.Entries, error) {
	content, err := b.read(name)
	if err != nil {
		return nil, err
	}
	return allowfile.Tally(path.Base(name), content)
}

func (b *builder) addAllow(name string) error {
	entries, err := b.allowEntries(name)
	if err != nil {
		b.format = append(b.format, unreadable+name+": "+err.Error())
	}
	for _, entry := range entries {
		b.entries[key(familyAllow, name, entry.Key)] = strconv.Itoa(entry.Count)
	}
	return nil
}

func (b *builder) addToolTest(name string) error {
	b.entries.add(key(familyToolTest, path.Dir(name)))
	return b.addGo(name)
}

func (b *builder) digestAs(kind family) func(name string) error {
	return func(name string) error {
		content, err := b.read(name)
		if err != nil {
			return err
		}
		b.entries[key(kind, name)] = digest(content)
		return nil
	}
}

func (b *builder) module() (string, error) {
	content, found, err := b.tree.read(goModPath)
	if err != nil || !found {
		return "", err
	}
	return load.ModulePath(content)
}
