package main

import (
	"cmp"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/gitx"
	"github.com/DmytroLysenko1/faultline/hack/internal/load"
)

const (
	depguardPath = "linters.settings.depguard.rules"
	depguardDeny = "depguard.deny[]"
	allFiles     = "$all"
	testFiles    = "$test"
	negation     = "!"
	anyDepth     = "**"
	anyName      = "*"
	anyCharacter = "?"
)

type denyRule struct {
	Files []string `yaml:"files"`
	Deny  []struct {
		Pkg string `yaml:"pkg"`
	} `yaml:"deny"`
}

type depguardScope struct {
	files    []string
	module   string
	original map[string]string
}

type filePattern struct {
	negated bool
	matches func(name string) bool
}

func (b *builder) addDepguard(rules map[string]denyRule) {
	for _, rule := range rules {
		b.addDenyRule(rule)
	}
}

func (b *builder) addDenyRule(rule denyRule) {
	patterns := patternsOf(rule.Files)
	denied := countWhere(b.scope.files, func(name string) bool {
		return applies(patterns, cmp.Or(b.scope.original[name], name))
	})
	if denied == 0 {
		return
	}
	for _, deny := range rule.Deny {
		if b.scope.live(deny.Pkg) {
			b.entries.addCount(key(familyGolangci, golangciPath, depguardDeny, deny.Pkg), denied)
		}
	}
}

func (s depguardScope) before(renames map[string]string) depguardScope {
	original := make(map[string]string, len(renames))
	for from, to := range renames {
		original[to] = from
	}
	return depguardScope{
		files:    s.files,
		module:   s.module,
		original: original,
	}
}

func countWhere(files []string, keep func(name string) bool) int {
	count := 0
	for _, name := range files {
		if keep(name) {
			count++
		}
	}
	return count
}

func applies(patterns []filePattern, name string) bool {
	matched := false
	for _, each := range patterns {
		if each.matches(name) && each.negated {
			return false
		}
		matched = matched || each.matches(name)
	}
	return matched
}

func patternsOf(files []string) []filePattern {
	patterns := make([]filePattern, 0, len(files))
	for _, raw := range files {
		text, negated := strings.CutPrefix(raw, negation)
		patterns = append(patterns, filePattern{
			negated: negated,
			matches: fileMatcher(text),
		})
	}
	return patterns
}

func fileMatcher(text string) func(name string) bool {
	switch text {
	case allFiles:
		return func(string) bool {
			return true
		}
	case testFiles:
		return load.TestFile
	}
	glob := globExpression(text)
	return func(name string) bool {
		return glob.MatchString(gitx.PathSlash + name)
	}
}

func globExpression(text string) *regexp.Regexp {
	replacer := strings.NewReplacer(
		regexp.QuoteMeta(anyDepth), ".*",
		regexp.QuoteMeta(anyName), "[^/]*",
		regexp.QuoteMeta(anyCharacter), "[^/]",
	)
	return regexp.MustCompile("^" + replacer.Replace(regexp.QuoteMeta(text)) + "$")
}

func (s depguardScope) live(pkg string) bool {
	relative, inModule := strings.CutPrefix(pkg+gitx.PathSlash, s.module+gitx.PathSlash)
	if !inModule {
		return true
	}
	return slices.ContainsFunc(s.files, func(name string) bool {
		return strings.HasPrefix(path.Dir(name)+gitx.PathSlash, relative)
	})
}

func (l ledger) addCount(entry string, count int) {
	current, err := strconv.Atoi(l[entry])
	if err != nil {
		current = 0
	}
	l[entry] = strconv.Itoa(current + count)
}

type golangciRules struct {
	Linters struct {
		Settings struct {
			Depguard struct {
				Rules map[string]denyRule `yaml:"rules"`
			} `yaml:"depguard"`
		} `yaml:"settings"`
	} `yaml:"linters"`
}
