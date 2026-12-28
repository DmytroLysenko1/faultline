package membudget

import (
	"errors"
	"fmt"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/size"
)

const (
	SharePercent = 85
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
	refusal := &overBudgetError{
		Worst: Total(parts),
		Limit: limit,
		Parts: parts,
	}
	if refusal.excess() <= 0 {
		return nil
	}
	return fielderr.Refused(refusal)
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
