package repopath

import (
	"path"
	"path/filepath"
	"slices"
	"strings"
)

const Slash = "/"

const (
	CmdDir       = "cmd"
	hackDir      = "hack"
	goSuffix     = ".go"
	testSuffix   = "_test.go"
	testdataDir  = "testdata"
	harnessRoot  = "test"
	harnessMark  = "test"
	generatedDir = "gen"
	protoSuffix  = ".pb.go"
)

func GoFile(name string) bool {
	return strings.HasSuffix(name, goSuffix)
}

func TestFile(name string) bool {
	return strings.HasSuffix(name, testSuffix)
}

func InTestdata(relative string) bool {
	return slices.Contains(segments(relative), testdataDir)
}

func GeneratedPath(relative string) bool {
	return slices.Contains(segments(relative), generatedDir) || strings.HasSuffix(relative, protoSuffix)
}

func Harness(dir string) bool {
	if filepath.ToSlash(dir) == harnessRoot || below(dir, harnessRoot) {
		return true
	}
	return strings.HasSuffix(path.Base(dir), harnessMark)
}

func InHack(relative string) bool {
	return below(relative, hackDir)
}

func InCmd(relative string) bool {
	_, inside := CutCmd(relative)
	return inside
}

func CutCmd(relative string) (string, bool) {
	return strings.CutPrefix(filepath.ToSlash(relative), CmdDir+Slash)
}

func below(relative, dir string) bool {
	return strings.HasPrefix(filepath.ToSlash(relative), dir+Slash)
}

func segments(relative string) []string {
	return strings.Split(filepath.ToSlash(relative), Slash)
}
