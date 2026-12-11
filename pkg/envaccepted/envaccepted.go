package envaccepted

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

var (
	ErrGrammar = errors.New("env-accepted line is not one upper-case env name")
	ErrOrder   = errors.New("env-accepted names are not sorted and unique")
)

const (
	File      = "testdata/env-accepted"
	lineBreak = "\n"
)

const (
	underscore byte = '_'
	firstDigit byte = '0'
	lastDigit  byte = '9'
	firstUpper byte = 'A'
	lastUpper  byte = 'Z'
)

func Parse(content string) ([]string, error) {
	if content == "" {
		return nil, nil
	}
	names := strings.Split(strings.TrimSuffix(content, lineBreak), lineBreak)
	if err := grammar(names); err != nil {
		return nil, err
	}
	if !slices.IsSorted(names) || len(slices.Compact(slices.Clone(names))) != len(names) {
		return nil, ErrOrder
	}
	return names, nil
}

func grammar(names []string) error {
	for number, name := range names {
		if !Name(name) {
			return fmt.Errorf("line %d %q: %w", number+1, name, ErrGrammar)
		}
	}
	return nil
}

func Name(name string) bool {
	if name == "" || !upper(name[0]) {
		return false
	}
	for index := range len(name) {
		if !nameByte(name[index]) {
			return false
		}
	}
	return true
}

func nameByte(char byte) bool {
	return upper(char) || char == underscore || (firstDigit <= char && char <= lastDigit)
}

func upper(char byte) bool {
	return firstUpper <= char && char <= lastUpper
}
