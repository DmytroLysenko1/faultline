package fielderrtest

import (
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

func Render(err error) []string {
	leaves := fielderr.Leaves(err)
	if leaves == nil {
		return nil
	}
	text := make([]string, 0, len(leaves))
	for _, leaf := range leaves {
		text = append(text, leaf.Render(asNamed))
	}
	return text
}

func asNamed(name fielderr.Name) fielderr.Name {
	return name
}
