package main

import (
	"context"
	"path"
	"regexp"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/gitx"
	"github.com/DmytroLysenko1/faultline/hack/internal/repopath"
)

const (
	headingMark   = "#"
	refJoint      = ":"
	lineBreak     = "\n"
	allMatches    = -1
	firstSubmatch = 1
	urlTail       = `[^\s)\]>|\x60]*`
	schemeURL     = `\b[A-Za-z][A-Za-z0-9+.-]*://` + urlTail
	hostURL       = `(^|[^A-Za-z0-9_./-])(?:[A-Za-z0-9-]+\.)+[A-Za-z]{2,}(?::[0-9]+)?/` + urlTail
	urlBlank      = "${1} "
)

type reference struct {
	doc  string
	line int
	path string
}

type matchers struct {
	pathReference *regexp.Regexp
	symbolSuffix  *regexp.Regexp
	bareFile      *regexp.Regexp
	url           *regexp.Regexp
}

type docScan struct {
	matchers
	doc        string
	headingDir string
	references []reference
}

func newMatchers() matchers {
	return matchers{
		pathReference: regexp.MustCompile(`\b(?:cmd|internal|pkg|hack|test|deploy|docs)/[A-Za-z0-9_./-]*[A-Za-z0-9_/]`),
		symbolSuffix:  regexp.MustCompile(`\.[A-Z][A-Za-z0-9_]*$`),
		bareFile:      regexp.MustCompile(`(?:^|[\s(\x60])([A-Za-z0-9_]+\.(?:go|sh|allow|yml|map))\b`),
		url:           regexp.MustCompile(schemeURL + "|" + hostURL),
	}
}

func referencesIn(ctx context.Context, scanner matchers, repo, ref, doc string) ([]reference, error) {
	output, err := gitx.Output(ctx, repo, "", "show", ref+refJoint+doc)
	if err != nil {
		return nil, err
	}
	scan := docScan{
		matchers: scanner,
		doc:      doc,
	}
	for index, text := range strings.Split(string(output), lineBreak) {
		scan.line(index+1, scanner.url.ReplaceAllString(text, urlBlank))
	}
	return scan.references, nil
}

func (s *docScan) line(number int, text string) {
	found := s.pathReference.FindAllString(text, allMatches)
	for _, each := range found {
		s.add(number, s.symbolSuffix.ReplaceAllString(strings.TrimSuffix(each, repopath.Slash), ""))
	}
	if strings.HasPrefix(text, headingMark) {
		s.headingDir = directoryOf(found)
		return
	}
	if s.headingDir != "" {
		s.addBareFiles(number, text)
	}
}

func (s *docScan) addBareFiles(number int, text string) {
	for _, match := range s.bareFile.FindAllStringSubmatch(text, allMatches) {
		s.add(number, path.Join(s.headingDir, match[firstSubmatch]))
	}
}

func (s *docScan) add(number int, target string) {
	s.references = append(s.references, reference{
		doc:  s.doc,
		line: number,
		path: target,
	})
}

func directoryOf(found []string) string {
	for _, each := range found {
		if path.Ext(each) == "" {
			return strings.TrimSuffix(each, repopath.Slash)
		}
	}
	return ""
}
