package cliusage

import (
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

type Error string

func (e Error) Error() string {
	return string(e)
}

func Refused(text string) error {
	return fielderr.Refused(Error(text))
}
