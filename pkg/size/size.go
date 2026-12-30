package size

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

const (
	KiB = 1 << 10
	MiB = 1 << 20
	GiB = 1 << 30
	TiB = 1 << 40

	positiveInt64Bits = 63
)

var (
	ErrNotDigits   = errors.New("not an unsigned decimal integer")
	ErrUnknownUnit = errors.New("unknown size unit")
	ErrOverflow    = errors.New("value overflows int64")
)

type Unit struct {
	Suffix string
	Bytes  int64
}

func ConfigUnits() []Unit {
	return []Unit{
		{
			Suffix: "GiB",
			Bytes:  GiB,
		},
		{
			Suffix: "MiB",
			Bytes:  MiB,
		},
		{
			Suffix: "KiB",
			Bytes:  KiB,
		},
		{
			Suffix: "B",
			Bytes:  1,
		},
	}
}

func RuntimeUnits() []Unit {
	return append([]Unit{
		{
			Suffix: "TiB",
			Bytes:  TiB,
		},
	}, ConfigUnits()...)
}

func ParseUnsigned(raw string) (int64, error) {
	value, err := strconv.ParseUint(raw, 10, positiveInt64Bits)
	if errors.Is(err, strconv.ErrRange) {
		return 0, fmt.Errorf("%w: %w", ErrOverflow, err)
	}
	if err != nil {
		return 0, ErrNotDigits
	}
	return int64(value), nil
}

func Parse(raw string, units []Unit) (int64, error) {
	for _, unit := range units {
		number, found := strings.CutSuffix(raw, unit.Suffix)
		if !found {
			continue
		}
		return scale(number, unit.Bytes)
	}
	return 0, ErrUnknownUnit
}

func scale(number string, unit int64) (int64, error) {
	value, err := ParseUnsigned(number)
	if err != nil {
		return 0, err
	}
	if value > math.MaxInt64/unit {
		return 0, ErrOverflow
	}
	return value * unit, nil
}

func Format(bytes int64) string {
	for _, unit := range ConfigUnits() {
		if bytes%unit.Bytes == 0 && bytes >= unit.Bytes {
			return strconv.FormatInt(bytes/unit.Bytes, 10) + unit.Suffix
		}
	}
	return strconv.FormatInt(bytes, 10) + "B"
}
