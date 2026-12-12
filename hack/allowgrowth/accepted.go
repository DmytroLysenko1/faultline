package main

import (
	"fmt"
	"path"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/gitx"
	"github.com/DmytroLysenko1/faultline/pkg/envaccepted"
)

func isAcceptedFile(name string) bool {
	rest, inCmd := strings.CutPrefix(name, cmdPrefix)
	command, file, found := strings.Cut(rest, gitx.PathSlash)
	return inCmd && found && command != "" && file == envaccepted.File
}

func (b *builder) addAccepted(name string) error {
	content, err := b.read(name)
	if err != nil {
		return err
	}
	names, err := envaccepted.Parse(string(content))
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	for _, each := range names {
		b.entries.add(key(familyAccepted, path.Clean(name), each))
	}
	return nil
}
