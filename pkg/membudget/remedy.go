package membudget

import (
	"strconv"
	"strings"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/size"
)

type Action string

const (
	ActionLower Action = "lower"
	ActionRaise Action = "raise"
	ActionEmpty Action = "empty"
)

const (
	wordSeparator  = " "
	nameSeparator  = ", "
	alternative    = " or "
	targetPrefix   = " to "
	notEnoughAlone = ", not enough alone"
	alreadyLowest  = " is already at its lowest value"
)

type Share struct {
	Bytes int64
	Least int64
	Each  int64
}

type Remedy struct {
	Action Action
	Fields []fielderr.Name
	Share  Share
}

func Lower(fields ...fielderr.Name) Remedy {
	return Remedy{
		Action: ActionLower,
		Fields: fields,
	}
}

func LowerTo(field fielderr.Name, share Share) Remedy {
	return Remedy{
		Action: ActionLower,
		Fields: []fielderr.Name{field},
		Share:  share,
	}
}

func Raise(fields ...fielderr.Name) Remedy {
	return Remedy{
		Action: ActionRaise,
		Fields: fields,
	}
}

func Empty(field fielderr.Name) Remedy {
	return Remedy{
		Action: ActionEmpty,
		Fields: []fielderr.Name{field},
	}
}

func Advice(remedies []Remedy, rename func(name fielderr.Name) fielderr.Name) string {
	return advice(remedies, 0, rename)
}

func advice(remedies []Remedy, excess int64, rename func(name fielderr.Name) fielderr.Name) string {
	texts := make([]string, 0, len(remedies))
	for i := range remedies {
		texts = append(texts, remedies[i].text(excess, rename))
	}
	return strings.Join(texts, alternative)
}

func (r *Remedy) text(excess int64, rename func(name fielderr.Name) fielderr.Name) string {
	names := make([]string, 0, len(r.Fields))
	for _, field := range r.Fields {
		names = append(names, string(rename(field)))
	}
	named := strings.Join(names, nameSeparator)
	if r.Share.Bytes > 0 && r.Share.Bytes <= r.Share.Least {
		return named + alreadyLowest
	}
	return string(r.Action) + wordSeparator + named + r.Share.target(excess)
}

func (s Share) target(excess int64) string {
	if s.Bytes == 0 {
		return ""
	}
	fits := s.Bytes - excess
	if fits < s.Least {
		return notEnoughAlone
	}
	if s.Each > 0 {
		return targetPrefix + strconv.FormatInt(fits/s.Each, 10)
	}
	return targetPrefix + size.Format(max(fits/size.MiB*size.MiB, s.Least))
}
