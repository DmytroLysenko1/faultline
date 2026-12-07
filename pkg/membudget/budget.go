package membudget

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/size"
)

const (
	SharePercent       = 85
	percent            = 100
	mibFormat          = "%.1f MiB"
	contributionFormat = "%s %s"
	contributionSep    = ", "
)

var ErrOverBudget = errors.New("worst-case memory exceeds the budget")

type Contribution struct {
	Name  string
	Bytes int64
}

type Process struct {
	Requested      Requested
	ReadCgroup     func() ([]byte, error)
	SetMemoryLimit func(limit int64) int64
}

func Enforce(process Process, policy Policy, parts []Contribution) (Setting, error) {
	memory, err := memoryLimit(process.Requested, policy, process.ReadCgroup)
	if err != nil {
		return Setting{}, err
	}
	process.SetMemoryLimit(memory.Bytes)
	if err := Check(parts, memory.Bytes); err != nil {
		return Setting{}, err
	}
	return memory, nil
}

func Check(parts []Contribution, limit int64) error {
	worst := Total(parts)
	allowed := limit / percent * SharePercent
	if worst <= allowed {
		return nil
	}
	return fielderr.Refused(fmt.Errorf(
		"%w: %s > %d%% of GOMEMLIMIT %s (%s)",
		ErrOverBudget, InMiB(worst), SharePercent,
		InMiB(limit), Breakdown(parts)))
}

func Total(parts []Contribution) int64 {
	var sum int64
	for _, part := range parts {
		sum += part.Bytes
	}
	return sum
}

func Breakdown(parts []Contribution) string {
	sorted := slices.SortedFunc(slices.Values(parts), func(a, b Contribution) int {
		return cmp.Compare(b.Bytes, a.Bytes)
	})
	described := make([]string, 0, len(sorted))
	for _, part := range sorted {
		described = append(described, fmt.Sprintf(contributionFormat, part.Name, InMiB(part.Bytes)))
	}
	return strings.Join(described, contributionSep)
}

func InMiB(bytes int64) string {
	return fmt.Sprintf(mibFormat, float64(bytes)/size.MiB)
}
