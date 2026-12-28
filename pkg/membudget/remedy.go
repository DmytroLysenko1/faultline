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
	ActionUnset Action = "unset"
)

const (
	wordSeparator  = " "
	nameSeparator  = ", "
	alternative    = " or "
	targetPrefix   = " to "
	notEnoughAlone = ", not enough alone"
	mibSuffix      = "MiB"
)

type Share struct {
	Bytes int64
	Least int64
	Unit  size.Unit
}

type Remedy struct {
	Action Action
	Fields []fielderr.Name
	Share  Share
}

func MiB() size.Unit {
	return size.Unit{
		Suffix: mibSuffix,
		Bytes:  size.MiB,
	}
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

func Raise(field fielderr.Name) Remedy {
	return Remedy{
		Action: ActionRaise,
		Fields: []fielderr.Name{field},
	}
}

func Unset(field fielderr.Name) Remedy {
	return Remedy{
		Action: ActionUnset,
		Fields: []fielderr.Name{field},
	}
}

func (r *Remedy) text(excess int64, rename func(name fielderr.Name) fielderr.Name) string {
	names := make([]string, 0, len(r.Fields))
	for _, field := range r.Fields {
		names = append(names, string(rename(field)))
	}
	return string(r.Action) + wordSeparator + strings.Join(names, nameSeparator) + r.Share.target(excess)
}

func (s Share) target(excess int64) string {
	if s.Unit.Bytes == 0 {
		return ""
	}
	units := (s.Bytes - excess) / s.Unit.Bytes
	if units*s.Unit.Bytes < max(s.Least, s.Unit.Bytes) {
		return notEnoughAlone
	}
	return targetPrefix + strconv.FormatInt(units, 10) + s.Unit.Suffix
}
