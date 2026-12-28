package membudget

import (
	"errors"
	"fmt"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/size"
)

const (
	sharePercent = 85
	percent      = 100
	mibFormat    = "%.1f MiB"
)

var ErrOverBudget = errors.New("worst-case memory exceeds the budget")

type Contribution struct {
	Name     string
	Bytes    int64
	Remedies []Remedy
}

type Process struct {
	Requested      Requested
	ReadCgroup     func() ([]byte, error)
	SetMemoryLimit func(limit int64) int64
}

func Enforce(process Process, policy Policy, parts []Contribution) (Setting, error) {
	container, bounded := containerLimit(process.ReadCgroup)
	memory, err := memoryLimit(process.Requested, policy, container, bounded)
	if err != nil {
		return Setting{}, err
	}
	process.SetMemoryLimit(memory.Bytes)
	ceiling := &memoryCeiling{
		Setting:   memory,
		Container: container,
		Policy:    policy,
	}
	if err := ceiling.check(parts); err != nil {
		return Setting{}, err
	}
	return memory, nil
}

func Check(parts []Contribution, limit int64) error {
	ceiling := &memoryCeiling{
		Setting: Setting{
			Bytes: limit,
		},
	}
	return ceiling.check(parts)
}

func (c *memoryCeiling) check(parts []Contribution) error {
	if Headroom(parts, c.Setting.Bytes) >= 0 {
		return nil
	}
	return fielderr.Refused(&overBudgetError{
		Parts:   parts,
		Ceiling: c,
	})
}

func Headroom(parts []Contribution, limit int64) int64 {
	return limit/percent*sharePercent - Total(parts)
}

func Total(parts []Contribution) int64 {
	var sum int64
	for _, part := range parts {
		sum += part.Bytes
	}
	return sum
}

func InMiB(bytes int64) string {
	return fmt.Sprintf(mibFormat, float64(bytes)/size.MiB)
}
