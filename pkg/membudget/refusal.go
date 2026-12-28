package membudget

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/size"
)

const (
	refusalFormat = "%s: %s > %d%% of GOMEMLIMIT %s, raise it to at least %s or reduce a part: %s"
	partFormat    = "%s %s (%s)"
	partSeparator = ", "
	partFixed     = "fixed"
)

type overBudgetError struct {
	Worst int64
	Limit int64
	Parts []Contribution
}

func (o *overBudgetError) Error() string {
	return o.TextWith(func(name fielderr.Name) fielderr.Name {
		return name
	})
}

func (*overBudgetError) Unwrap() error {
	return ErrOverBudget
}

func (o *overBudgetError) TextWith(rename func(name fielderr.Name) fielderr.Name) string {
	return fmt.Sprintf(refusalFormat, ErrOverBudget, InMiB(o.Worst), SharePercent, InMiB(o.Limit),
		size.Format(o.fittingLimit()), o.breakdown(rename))
}

func (o *overBudgetError) excess() int64 {
	return o.Worst - o.Limit/percent*SharePercent
}

func (o *overBudgetError) fittingLimit() int64 {
	limit := ceilDiv(o.Worst, SharePercent) * percent
	return ceilDiv(limit, size.MiB) * size.MiB
}

func ceilDiv(dividend, divisor int64) int64 {
	return (dividend + divisor - 1) / divisor
}

func (o *overBudgetError) breakdown(rename func(name fielderr.Name) fielderr.Name) string {
	largestFirst := slices.SortedStableFunc(slices.Values(o.Parts), func(a, b Contribution) int {
		return cmp.Compare(b.Bytes, a.Bytes)
	})
	described := make([]string, 0, len(largestFirst))
	for _, part := range largestFirst {
		described = append(described, fmt.Sprintf(partFormat, part.Name, InMiB(part.Bytes), part.advice(o.excess(), rename)))
	}
	return strings.Join(described, partSeparator)
}

func (c *Contribution) advice(excess int64, rename func(name fielderr.Name) fielderr.Name) string {
	if len(c.Remedies) == 0 {
		return partFixed
	}
	advice := make([]string, 0, len(c.Remedies))
	for _, remedy := range c.Remedies {
		advice = append(advice, remedy.text(excess, rename))
	}
	return strings.Join(advice, alternative)
}
