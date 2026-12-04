package fielderrtest

import (
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

type Names map[fielderr.Name]fielderr.Name

func Render(err error, names Names) []string {
	leaves := fielderr.Leaves(err)
	if leaves == nil {
		return nil
	}
	text := make([]string, 0, len(leaves))
	for _, leaf := range leaves {
		text = append(text, leaf.Render(names.rename))
	}
	return text
}

func (n Names) rename(name fielderr.Name) fielderr.Name {
	renamed, known := n[name]
	if !known {
		return name
	}
	return renamed
}
