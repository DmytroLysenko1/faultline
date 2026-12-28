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
	refusalFormat = "%s: %s > %d%% of GOMEMLIMIT %s, %s or reduce a part: %s"
	raiseLimit    = "raise it to at least %s"
	raiseBoth     = raiseLimit + " and the container memory above that"
	raiseMemory   = "derived from the container memory %s, raise that memory to at least %s"
	partFormat    = "%s %s (%s)"
	partSeparator = ", "
	partFixed     = "fixed"
)

type overBudgetError struct {
	Parts   []Contribution
	Ceiling *memoryCeiling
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
	return fmt.Sprintf(refusalFormat, ErrOverBudget, InMiB(Total(o.Parts)), sharePercent, InMiB(o.Ceiling.Setting.Bytes),
		o.Ceiling.raise(Total(o.Parts)), o.breakdown(rename))
}

func (c *memoryCeiling) raise(worst int64) string {
	limit := ceilDiv(worst, sharePercent) * percent
	if c.Setting.Source == SourceCgroup {
		return fmt.Sprintf(raiseMemory, InMiB(c.Container), size.Format(inWholeMiB(c.Policy.containerDeriving(limit))))
	}
	fitting := inWholeMiB(limit)
	if c.Container > 0 && fitting > c.Container {
		return fmt.Sprintf(raiseBoth, size.Format(fitting))
	}
	return fmt.Sprintf(raiseLimit, size.Format(fitting))
}

func inWholeMiB(bytes int64) int64 {
	return ceilDiv(bytes, size.MiB) * size.MiB
}

func ceilDiv(dividend, divisor int64) int64 {
	return (dividend + divisor - 1) / divisor
}

func (o *overBudgetError) breakdown(rename func(name fielderr.Name) fielderr.Name) string {
	largestFirst := slices.SortedStableFunc(slices.Values(o.Parts), func(a, b Contribution) int {
		return cmp.Compare(b.Bytes, a.Bytes)
	})
	excess := -Headroom(o.Parts, o.Ceiling.Setting.Bytes)
	described := make([]string, 0, len(largestFirst))
	for _, part := range largestFirst {
		described = append(described, fmt.Sprintf(partFormat, part.Name, InMiB(part.Bytes), part.advice(excess, rename)))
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
